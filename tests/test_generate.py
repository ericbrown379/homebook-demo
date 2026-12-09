from datetime import date

import duckdb
import pytest

from synthetic.generate import generate

END = date(2026, 6, 30)  # 18 months: Jan 2025 to Jun 2026

# The dedupe / pending / removed logic of stg_plaid__transactions, with the
# dbt source() calls replaced by table names.
STAGING_SQL = """
with ranked as (
    select *,
        json_extract_string(raw_json, '$.pending_transaction_id') as pending_transaction_id,
        row_number() over (partition by transaction_id order by ingested_at desc) as rn
    from raw.plaid_transactions
)
select * from ranked
where rn = 1
  and transaction_id not in (
      select pending_transaction_id from ranked where pending_transaction_id is not null)
  and transaction_id not in (select transaction_id from raw.plaid_removed_transactions)
"""


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    path = tmp_path_factory.mktemp("demo") / "demo.duckdb"
    generate(path, end=END)
    conn = duckdb.connect(str(path), read_only=True)
    yield conn
    conn.close()


def scalar(conn, sql):
    return conn.execute(sql).fetchone()[0]


def test_same_seed_same_data(tmp_path):
    a, b = tmp_path / "a.duckdb", tmp_path / "b.duckdb"
    generate(a, seed=7, end=date(2026, 3, 31), months=3)
    generate(b, seed=7, end=date(2026, 3, 31), months=3)
    q = "select * from raw.plaid_transactions order by transaction_id, ingested_at"
    with duckdb.connect(str(a)) as ca, duckdb.connect(str(b)) as cb:
        assert ca.execute(q).fetchall() == cb.execute(q).fetchall()


def test_raw_tables_match_the_real_loader(db):
    cols = dict(db.execute("""
        select table_name, string_agg(column_name, ',' order by ordinal_position)
        from information_schema.columns where table_schema = 'raw' group by 1
    """).fetchall())
    assert cols["plaid_transactions"] == (
        "ingested_at,item_id,account_id,transaction_id,posted,amount,name,merchant_name,"
        "pfc_primary,pfc_detailed,pfc_confidence,pending,raw_json")
    assert cols["plaid_accounts"] == (
        "ingested_at,item_id,account_id,name,official_name,type,subtype,"
        "balance_current,balance_available,iso_currency_code,raw_json")
    assert cols["plaid_removed_transactions"] == "ingested_at,item_id,transaction_id"
    assert cols["plaid_liabilities"] == "ingested_at,item_id,account_id,liability_type,raw_json"


def test_covers_the_window(db):
    lo, hi = db.execute("select min(posted), max(posted) from raw.plaid_transactions").fetchone()
    assert lo <= date(2025, 1, 3) and hi >= date(2026, 6, 25)


def test_plaid_sign_convention(db):
    assert scalar(db, "select max(amount) from raw.plaid_transactions where pfc_detailed = 'INCOME_SALARY'") < 0
    assert scalar(db, "select min(amount) from raw.plaid_transactions where pfc_detailed = 'RENT_AND_UTILITIES_RENT'") > 0


def test_contains_every_sync_quirk_staging_handles(db):
    assert scalar(db, "select count(*) from raw.plaid_transactions where pending") > 20
    assert scalar(db, """select count(*) from (select transaction_id from raw.plaid_transactions
                         where not pending group by 1 having count(*) > 1)""") > 0
    assert scalar(db, "select count(*) from raw.plaid_removed_transactions") > 0


def test_staging_logic_leaves_one_clean_row_per_transaction(db):
    rows = db.execute(f"select count(*), count(distinct transaction_id), count(*) filter (where pending) from ({STAGING_SQL})").fetchone()
    total, distinct, pending = rows
    assert total == distinct
    assert pending == 0  # every pending charge in the demo later posts


def test_card_is_paid_in_full_and_checking_stays_positive(db):
    assert scalar(db, "select min(balance_current) from raw.plaid_accounts where subtype = 'checking'") > 0
    assert scalar(db, "select max(balance_current) from raw.plaid_accounts where subtype = 'credit card'") < 8_000


def test_liabilities_parse_like_staging(db):
    apr = scalar(db, """
        select json_extract_string(apr, '$.apr_percentage')::double
        from (select unnest(json_extract(raw_json, '$.aprs[*]')) as apr
              from raw.plaid_liabilities where liability_type = 'credit' limit 1)
        where json_extract_string(apr, '$.apr_type') = 'purchase_apr'
    """)
    assert apr == 24.99
    loan_rate = scalar(db, """select max(json_extract_string(raw_json, '$.interest_rate_percentage')::double)
                              from raw.plaid_liabilities where liability_type = 'student'""")
    assert loan_rate == 5.05
    assert scalar(db, "select count(*) from raw.plaid_liabilities") == 2 * 18  # card + loan, monthly


def test_default_window_ends_yesterday(tmp_path):
    from datetime import timedelta
    path = tmp_path / "now.duckdb"
    generate(path, months=2)
    with duckdb.connect(str(path)) as conn:
        assert scalar(conn, "select max(posted) from raw.plaid_transactions where not pending") <= date.today() - timedelta(days=1)
        assert scalar(conn, "select max(ingested_at)::date from raw.plaid_accounts") == date.today()
