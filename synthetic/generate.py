"""Generate a fully synthetic personal-finance warehouse for the Homebook demo.

Writes the four raw Plaid tables the dbt staging layer reads, in the same
shape the real loader writes them:

    raw.plaid_accounts              one balance snapshot per account per day
    raw.plaid_transactions          Plaid Sync API rows, raw_json included
    raw.plaid_removed_transactions  ids Plaid reported as deleted
    raw.plaid_liabilities           monthly credit card and student loan snapshots

Every person, institution, merchant and amount is invented. Nothing here is
derived from real account data. The data runs for --months months up to
--end (default: yesterday). The same --seed and --end always produce the
same database, so tests and screenshots are reproducible.

Amounts follow Plaid's convention: positive is money out, negative is money in.

The data also contains the sync quirks the staging models exist to handle:
  * pending charges that later post under a new transaction_id, with the
    posted row naming the pending one in raw_json.pending_transaction_id
  * modified transactions re-sent under the same transaction_id (tip added)
  * transactions Plaid later reports as removed

Usage:
    python -m synthetic.generate --out demo.duckdb
"""

from __future__ import annotations

import argparse
import calendar
import json
import random
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path

import duckdb

# --- Fictional institutions and accounts ------------------------------------

BANK_ITEM = "item_demo_pinecrest"
CARD_ITEM = "item_demo_summit"
LOAN_ITEM = "item_demo_meridian"

CHECKING = "acc_demo_checking"
SAVINGS = "acc_demo_savings"
CARD = "acc_demo_card"
LOAN = "acc_demo_student_loan"

ACCOUNTS = {
    CHECKING: dict(item_id=BANK_ITEM, name="Everyday Checking",
                   official_name="Pinecrest Bank Everyday Checking",
                   type="depository", subtype="checking"),
    SAVINGS: dict(item_id=BANK_ITEM, name="High Yield Savings",
                  official_name="Pinecrest Bank High Yield Savings",
                  type="depository", subtype="savings"),
    CARD: dict(item_id=CARD_ITEM, name="Summit Rewards Card",
               official_name="Summit Rewards Visa",
               type="credit", subtype="credit card"),
    LOAN: dict(item_id=LOAN_ITEM, name="Student Loan",
               official_name="Meridian Loan Servicing Direct Loan",
               type="loan", subtype="student"),
}

# Paydays fall every other Friday on this grid, whatever window is generated.
# dbt's dim_pay_period anchors on the same date (var pay_anchor_date).
PAY_ANCHOR = date(2025, 1, 3)

CARD_LIMIT = 8_000.00
CARD_PURCHASE_APR = 24.99
LOAN_RATE = 5.05
SAVINGS_APY = 4.10
OPENING = {CHECKING: 1_800.00, SAVINGS: 3_000.00, CARD: 0.00, LOAN: 24_500.00}
RENT = 1_650.00

# --- Fictional merchants -----------------------------------------------------
# (name, merchant_name, pfc_detailed, payment_channel, low, high)

GROCERIES = [
    ("CORNER GROCER #114", "Corner Grocer", "FOOD_AND_DRINK_GROCERIES", "in store", 35, 140),
    ("FRESHWAY MARKET", "Freshway Market", "FOOD_AND_DRINK_GROCERIES", "in store", 20, 95),
]
DINING = [
    ("BEANSTALK COFFEE", "Beanstalk Coffee", "FOOD_AND_DRINK_COFFEE", "in store", 4, 9),
    ("TACO PLAZA", "Taco Plaza", "FOOD_AND_DRINK_FAST_FOOD", "in store", 9, 18),
    ("SUNDOWN BISTRO", "Sundown Bistro", "FOOD_AND_DRINK_RESTAURANT", "in store", 28, 75),
    ("NOODLE LANE", "Noodle Lane", "FOOD_AND_DRINK_RESTAURANT", "in store", 15, 40),
    ("DASHEAT* ORDER", "DashEat", "FOOD_AND_DRINK_RESTAURANT", "online", 18, 45),
]
TRANSPORT = [
    ("PRAIRIE FUEL 0921", "Prairie Fuel", "TRANSPORTATION_GAS", "in store", 32, 58),
    ("ZIPRIDE TRIP", "ZipRide", "TRANSPORTATION_TAXIS_AND_RIDE_SHARES", "online", 11, 34),
]
SHOPPING = [
    ("PARCELHUB MKTP", "ParcelHub", "GENERAL_MERCHANDISE_ONLINE_MARKETPLACES", "online", 12, 160),
    ("THREADS & CO", "Threads & Co", "GENERAL_MERCHANDISE_CLOTHING_AND_ACCESSORIES", "in store", 25, 140),
    ("VOLTBOX ELECTRONICS", "Voltbox", "GENERAL_MERCHANDISE_ELECTRONICS", "online", 30, 350),
    ("HOMEBASE HARDWARE", "Homebase Hardware", "HOME_IMPROVEMENT_HARDWARE", "in store", 10, 90),
]
OCCASIONAL = [
    ("CORNERSTONE PHARMACY", "Cornerstone Pharmacy", "MEDICAL_PHARMACIES_AND_SUPPLEMENTS", "in store", 8, 45),
    ("GLOW SALON", "Glow Salon", "PERSONAL_CARE_HAIR_AND_BEAUTY", "in store", 30, 70),
    ("CINEMAX 12", "Cinemax 12", "ENTERTAINMENT_TV_AND_MOVIES", "in store", 14, 32),
]
# (day of month, name, merchant_name, pfc_detailed, amount, account)
SUBSCRIPTIONS = [
    (4, "BRIGHTWAVE WIRELESS", "Brightwave Wireless", "RENT_AND_UTILITIES_TELEPHONE", 85.00, CARD),
    (7, "STREAMLY", "Streamly", "ENTERTAINMENT_TV_AND_MOVIES", 15.49, CARD),
    (9, "TUNEBOX PREMIUM", "Tunebox", "ENTERTAINMENT_MUSIC_AND_AUDIO", 10.99, CARD),
    (10, "IRONWORKS GYM", "Ironworks Gym", "PERSONAL_CARE_GYMS_AND_FITNESS_CENTERS", 39.99, CARD),
    (20, "FIBERLINK INTERNET", "Fiberlink", "RENT_AND_UTILITIES_INTERNET_AND_CABLE", 65.00, CARD),
]


@dataclass
class Txn:
    account_id: str
    posted: date
    amount: float
    name: str
    merchant_name: str | None
    pfc_detailed: str
    payment_channel: str = "other"
    transaction_id: str = ""
    removed: bool = False

    @property
    def pfc_primary(self) -> str:
        return primary_of(self.pfc_detailed)


def months_back(end: date, months: int) -> date:
    """First day of the month `months - 1` months before `end`'s month."""
    y, m = divmod(end.year * 12 + end.month - 1 - (months - 1), 12)
    return date(y, m + 1, 1)


@dataclass
class Generator:
    seed: int = 42
    # Last day of data. Defaults to yesterday, so the forecast models, which
    # look back 90 to 180 days from today, always have recent history.
    end: date = field(default_factory=lambda: date.today() - timedelta(days=1))
    months: int = 18
    rng: random.Random = field(init=False)
    txns: list[Txn] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self.start = months_back(self.end, self.months)

    # -- helpers ---------------------------------------------------------------

    def new_id(self, prefix: str = "txn") -> str:
        return f"{prefix}_{self.rng.getrandbits(80):020x}"

    def money(self, low: float, high: float) -> float:
        return round(self.rng.uniform(low, high), 2)

    def add(self, txn: Txn) -> Txn:
        txn.transaction_id = txn.transaction_id or self.new_id()
        self.txns.append(txn)
        return txn

    def merchant_charge(self, day: date, choices, scale: float = 1.0) -> None:
        name, merchant, pfc, channel, low, high = self.rng.choice(choices)
        self.add(Txn(CARD, day, round(self.money(low, high) * scale, 2),
                     name, merchant, pfc, channel))

    # -- the persona's money -----------------------------------------------------

    def build(self) -> None:
        day = self.start
        while day <= self.end:
            months_in = (day.year - self.start.year) * 12 + day.month - self.start.month
            is_payday = (day - PAY_ANCHOR).days % 14 == 0
            last_dom = calendar.monthrange(day.year, day.month)[1]

            if is_payday:
                # A 4% raise after the first year.
                base = 2_450 if months_in < 12 else 2_548
                self.add(Txn(CHECKING, day, -self.money(base - 15, base + 15),
                             "BRIGHTLINE ANALYTICS PAYROLL", "Brightline Analytics",
                             "INCOME_SALARY", "other"))
                self.transfer_to_savings(day, 250.00)

            if day.day == 1:
                self.add(Txn(CHECKING, day, RENT, "OAKVIEW APARTMENTS ACH",
                             "Oakview Apartments", "RENT_AND_UTILITIES_RENT", "other"))
            if day.day == 5:
                self.add(Txn(CHECKING, day, 400.00, "LEDGERLINE BROKERAGE CONTRIB",
                             "Ledgerline Brokerage", "TRANSFER_OUT_INVESTMENT_AND_RETIREMENT_FUNDS",
                             "other"))
            if day.day == 15:
                summer_or_winter = day.month in (1, 2, 7, 8, 12)
                self.add(Txn(CHECKING, day, self.money(95, 160) if summer_or_winter else self.money(60, 100),
                             "CITY POWER & LIGHT", "City Power & Light",
                             "RENT_AND_UTILITIES_GAS_AND_ELECTRICITY", "other"))
                self.add(Txn(CHECKING, day, 220.00, "MERIDIAN LOAN SVC PAYMENT",
                             "Meridian Loan Servicing", "LOAN_PAYMENTS_STUDENT_LOAN_PAYMENT", "other"))
            for dom, name, merchant, pfc, amount, acct in SUBSCRIPTIONS:
                if day.day == min(dom, last_dom):
                    self.add(Txn(acct, day, amount, name, merchant, pfc, "online"))

            self.daily_spending(day)

            if day.day == last_dom:
                self.savings_interest(day)
            if self.rng.random() < 0.004:
                self.add(Txn(CHECKING, day, 3.00, "OUT OF NETWORK ATM FEE", None,
                             "BANK_FEES_ATM_FEES", "other"))
            day += timedelta(days=1)

        self.trips()
        self.card_payments()

    def daily_spending(self, day: date) -> None:
        holiday = 1.5 if day.month in (11, 12) else 1.0
        weekend = day.weekday() >= 5
        if self.rng.random() < (0.30 if weekend else 0.16):
            self.merchant_charge(day, GROCERIES)
        if self.rng.random() < (0.75 if weekend else 0.45):
            self.merchant_charge(day, DINING)
        if self.rng.random() < 0.20:
            self.merchant_charge(day, TRANSPORT)
        if self.rng.random() < 0.10 * holiday:
            self.merchant_charge(day, SHOPPING)
        if self.rng.random() < 0.04:
            self.merchant_charge(day, OCCASIONAL)
        if self.rng.random() < 0.006:
            self.add(Txn(CARD, day, self.money(180, 650), "LUGNUT AUTO CARE", "Lugnut Auto Care",
                         "GENERAL_SERVICES_AUTOMOTIVE", "in store"))

    def transfer_to_savings(self, day: date, amount: float) -> None:
        self.add(Txn(CHECKING, day, amount, "TRANSFER TO SAVINGS", None,
                     "TRANSFER_OUT_ACCOUNT_TRANSFER", "other"))
        self.add(Txn(SAVINGS, day, -amount, "TRANSFER FROM CHECKING", None,
                     "TRANSFER_IN_ACCOUNT_TRANSFER", "other"))

    def savings_interest(self, day: date) -> None:
        balance = -sum(t.amount for t in self.txns if t.account_id == SAVINGS and t.posted <= day)
        balance += OPENING[SAVINGS]
        interest = round(balance * SAVINGS_APY / 100 / 12, 2)
        if interest > 0:
            self.add(Txn(SAVINGS, day, -interest, "INTEREST PAYMENT", None,
                         "INCOME_INTEREST_EARNED", "other"))

    def trips(self) -> None:
        """Two trips a year: a flight booked ~6 weeks out, then lodging."""
        year = self.start.year
        while date(year, 1, 1) <= self.end:
            for month in (5, 10):
                trip = date(year, month, self.rng.randint(5, 22))
                booked = trip - timedelta(days=42)
                if self.start <= booked and trip + timedelta(days=4) <= self.end:
                    self.add(Txn(CARD, booked, self.money(260, 520), "SKYWARD AIRLINES",
                                 "Skyward Airlines", "TRAVEL_FLIGHTS", "online"))
                    self.add(Txn(CARD, trip + timedelta(days=3), self.money(380, 900),
                                 "HARBORVIEW HOTEL", "Harborview Hotel", "TRAVEL_LODGING", "in store"))
            year += 1

    def card_payments(self) -> None:
        """Statement closes on the 28th; paid in full from checking on the 22nd."""
        month = date(self.start.year, self.start.month, 28)
        while month <= self.end:
            statement = round(sum(t.amount for t in self.txns
                                  if t.account_id == CARD and t.posted <= month and not t.removed), 2)
            due = (month.replace(day=1) + timedelta(days=32)).replace(day=22)
            if statement > 0 and due <= self.end:
                self.add(Txn(CHECKING, due, statement, "SUMMIT CARD AUTOPAY", None,
                             "LOAN_PAYMENTS_CREDIT_CARD_PAYMENT", "other"))
                self.add(Txn(CARD, due, -statement, "AUTOPAY PAYMENT - THANK YOU", None,
                             "LOAN_PAYMENTS_CREDIT_CARD_PAYMENT", "other"))
            month = (month.replace(day=1) + timedelta(days=32)).replace(day=28)


def primary_of(pfc_detailed: str) -> str:
    for primary in ("RENT_AND_UTILITIES", "FOOD_AND_DRINK", "GENERAL_MERCHANDISE",
                    "GENERAL_SERVICES", "HOME_IMPROVEMENT", "LOAN_PAYMENTS", "PERSONAL_CARE",
                    "TRANSFER_OUT", "TRANSFER_IN", "TRANSPORTATION", "ENTERTAINMENT",
                    "BANK_FEES", "MEDICAL", "INCOME", "TRAVEL"):
        if pfc_detailed.startswith(primary + "_"):
            return primary
    return "OTHER"


# --- Turning the ledger into Plaid sync rows ---------------------------------

def synced_at(day: date, hour: int = 6) -> datetime:
    """The daily sync runs the morning after a transaction posts."""
    return datetime.combine(day + timedelta(days=1), time(hour, 0))


def raw_json(t: Txn, pending: bool, pending_id: str | None = None,
             amount: float | None = None) -> str:
    return json.dumps({
        "transaction_id": t.transaction_id,
        "account_id": t.account_id,
        "amount": t.amount if amount is None else amount,
        "iso_currency_code": "USD",
        "date": t.posted.isoformat(),
        "name": t.name,
        "merchant_name": t.merchant_name,
        "payment_channel": t.payment_channel,
        "pending": pending,
        "pending_transaction_id": pending_id,
        "personal_finance_category": {
            "primary": t.pfc_primary,
            "detailed": t.pfc_detailed,
            "confidence_level": "VERY_HIGH",
        },
    })


def transaction_rows(gen: Generator) -> tuple[list[tuple], list[tuple]]:
    """Return (plaid_transactions rows, plaid_removed_transactions rows)."""
    rng = random.Random(gen.seed + 1)
    rows: list[tuple] = []
    removed: list[tuple] = []
    item_of = {acct: meta["item_id"] for acct, meta in ACCOUNTS.items()}

    def row(t: Txn, ingested: datetime, posted: date, amount: float, pending: bool,
            txn_id: str, pending_id: str | None = None) -> tuple:
        return (ingested, item_of[t.account_id], t.account_id, txn_id, posted, amount,
                t.name, t.merchant_name, t.pfc_primary, t.pfc_detailed, "VERY_HIGH",
                pending, raw_json(t, pending, pending_id, amount))

    card_purchases = {t.transaction_id for t in gen.txns if t.account_id == CARD and t.amount > 0}
    for t in sorted(gen.txns, key=lambda x: (x.posted, x.transaction_id)):
        is_purchase = t.transaction_id in card_purchases
        roll = rng.random() if is_purchase else 1.0
        if roll < 0.05:
            # Seen pending a day or two earlier under its own id, then posted.
            pending_id = gen.new_id("pend")
            seen = t.posted - timedelta(days=rng.choice((1, 2)))
            rows.append(row(t, synced_at(seen), seen, t.amount, True, pending_id))
            rows.append(row(t, synced_at(t.posted), t.posted, t.amount, False,
                            t.transaction_id, pending_id))
        elif roll < 0.15 and t.pfc_detailed == "FOOD_AND_DRINK_RESTAURANT":
            # Pre-tip amount first, then the same id re-sent with the tip.
            pre_tip = round(t.amount / 1.2, 2)
            rows.append(row(t, synced_at(t.posted), t.posted, pre_tip, False, t.transaction_id))
            rows.append(row(t, synced_at(t.posted + timedelta(days=2)), t.posted, t.amount,
                            False, t.transaction_id))
        else:
            rows.append(row(t, synced_at(t.posted), t.posted, t.amount, False, t.transaction_id))

        if is_purchase and rng.random() < 0.015:
            # A duplicate charge the merchant voided; Plaid reports it removed.
            dup = Txn(t.account_id, t.posted, t.amount, t.name, t.merchant_name,
                      t.pfc_detailed, t.payment_channel, gen.new_id(), removed=True)
            rows.append(row(dup, synced_at(t.posted), t.posted, t.amount, False, dup.transaction_id))
            removed.append((synced_at(t.posted + timedelta(days=1)), item_of[CARD], dup.transaction_id))
    return rows, removed


def account_rows(gen: Generator) -> list[tuple]:
    """One snapshot per account per daily sync, balances computed from the ledger."""
    by_day: dict[tuple[str, date], float] = {}
    for t in gen.txns:
        by_day[(t.account_id, t.posted)] = by_day.get((t.account_id, t.posted), 0.0) + t.amount

    rows = []
    balance = dict(OPENING)
    day = gen.start
    while day <= gen.end:
        # Depository balances fall when money goes out; card balances rise.
        balance[CHECKING] -= by_day.get((CHECKING, day), 0.0)
        balance[SAVINGS] -= by_day.get((SAVINGS, day), 0.0)
        balance[CARD] += by_day.get((CARD, day), 0.0)
        if day.day == 15:  # the loan payment, net of a month's interest
            interest = balance[LOAN] * LOAN_RATE / 100 / 12
            balance[LOAN] -= 220.00 - interest
        for acct, meta in ACCOUNTS.items():
            current = round(balance[acct], 2)
            available = round(CARD_LIMIT - current, 2) if acct == CARD else (
                None if acct == LOAN else current)
            payload = {"account_id": acct, **meta,
                       "balances": {"current": current, "available": available,
                                    "limit": CARD_LIMIT if acct == CARD else None,
                                    "iso_currency_code": "USD"}}
            payload.pop("item_id")
            rows.append((synced_at(day), meta["item_id"], acct, meta["name"],
                         meta["official_name"], meta["type"], meta["subtype"],
                         current, available, "USD", json.dumps(payload)))
        day += timedelta(days=1)
    return rows


def liability_rows(gen: Generator, accounts: list[tuple]) -> list[tuple]:
    """Monthly snapshots on statement day (the 28th) for the card and the loan."""
    balance_on = {(r[2], r[0].date() - timedelta(days=1)): r[7] for r in accounts}
    card_pay = {t.posted: t.amount for t in gen.txns
                if t.account_id == CHECKING and t.pfc_detailed == "LOAN_PAYMENTS_CREDIT_CARD_PAYMENT"}
    rows = []
    day = date(gen.start.year, gen.start.month, 28)
    while day <= gen.end:
        last_card = max((d for d in card_pay if d <= day), default=None)
        statement = balance_on[(CARD, day)]
        card = {
            "account_id": CARD,
            "aprs": [
                {"apr_type": "purchase_apr", "apr_percentage": CARD_PURCHASE_APR},
                {"apr_type": "cash_apr", "apr_percentage": 29.99},
            ],
            "is_overdue": False,
            "last_statement_balance": statement,
            "last_statement_issue_date": day.isoformat(),
            "last_payment_amount": card_pay.get(last_card),
            "last_payment_date": last_card.isoformat() if last_card else None,
            "minimum_payment_amount": round(min(statement, max(35.0, statement * 0.02)), 2),
            "next_payment_due_date": (day.replace(day=1) + timedelta(days=32)).replace(day=22).isoformat(),
        }
        loan_balance = balance_on[(LOAN, day)]
        loan = {
            "account_id": LOAN,
            "loan_name": "Direct Unsubsidized Loan",
            "interest_rate_percentage": LOAN_RATE,
            "is_overdue": False,
            "last_payment_amount": 220.00,
            "last_payment_date": day.replace(day=15).isoformat(),
            "minimum_payment_amount": 220.00,
            "next_payment_due_date": (day.replace(day=1) + timedelta(days=32)).replace(day=15).isoformat(),
            "origination_principal_amount": 27_000.00,
            "outstanding_interest_amount": round(loan_balance * LOAN_RATE / 100 / 365 * 13, 2),
            "expected_payoff_date": "2036-06-15",
            "loan_status": {"type": "repayment"},
            "repayment_plan": {"type": "standard"},
        }
        ingested = synced_at(day)
        rows.append((ingested, CARD_ITEM, CARD, "credit", json.dumps(card)))
        rows.append((ingested, LOAN_ITEM, LOAN, "student", json.dumps(loan)))
        day = (day.replace(day=1) + timedelta(days=32)).replace(day=28)
    return rows


# --- Writing the warehouse ---------------------------------------------------
# DDL matches the real loader's raw tables column for column.

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE OR REPLACE TABLE raw.plaid_accounts (
    ingested_at TIMESTAMP, item_id VARCHAR, account_id VARCHAR, name VARCHAR,
    official_name VARCHAR, type VARCHAR, subtype VARCHAR, balance_current DOUBLE,
    balance_available DOUBLE, iso_currency_code VARCHAR, raw_json JSON);
CREATE OR REPLACE TABLE raw.plaid_transactions (
    ingested_at TIMESTAMP, item_id VARCHAR, account_id VARCHAR, transaction_id VARCHAR,
    posted DATE, amount DOUBLE, name VARCHAR, merchant_name VARCHAR, pfc_primary VARCHAR,
    pfc_detailed VARCHAR, pfc_confidence VARCHAR, pending BOOLEAN, raw_json JSON);
CREATE OR REPLACE TABLE raw.plaid_removed_transactions (
    ingested_at TIMESTAMP, item_id VARCHAR, transaction_id VARCHAR);
CREATE OR REPLACE TABLE raw.plaid_liabilities (
    ingested_at TIMESTAMP, item_id VARCHAR, account_id VARCHAR, liability_type VARCHAR,
    raw_json VARCHAR);
"""


def generate(out: Path, seed: int = 42, end: date | None = None,
             months: int = 18) -> dict[str, int]:
    gen = Generator(seed=seed, months=months) if end is None else Generator(seed=seed, end=end, months=months)
    gen.build()
    txns, removed = transaction_rows(gen)
    accounts = account_rows(gen)
    liabilities = liability_rows(gen, accounts)

    with duckdb.connect(str(out)) as conn:
        conn.execute(DDL)
        for table, rows in (("plaid_transactions", txns),
                            ("plaid_removed_transactions", removed),
                            ("plaid_accounts", accounts),
                            ("plaid_liabilities", liabilities)):
            if rows:
                marks = ", ".join("?" * len(rows[0]))
                conn.executemany(f"INSERT INTO raw.{table} VALUES ({marks})", rows)
    return {"plaid_transactions": len(txns), "plaid_removed_transactions": len(removed),
            "plaid_accounts": len(accounts), "plaid_liabilities": len(liabilities)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", type=Path, default=Path("demo.duckdb"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--end", type=date.fromisoformat, default=None,
                        help="last day of data (default: yesterday)")
    parser.add_argument("--months", type=int, default=18)
    args = parser.parse_args()
    counts = generate(args.out, args.seed, args.end, args.months)
    for table, n in counts.items():
        print(f"raw.{table:<28} {n:>6,} rows")
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
