"""Which XBRL concepts feed which Homebook metric.

Companies tag the same idea differently (revenue alone has four common tags), so each
metric lists candidates by priority: 1 wins when a company reports more than one for
the same period.

kind: "flow" (income/cash flow, has a start and end) or "instant" (balance sheet).
Tuples: (metric, taxonomy, concept, priority, kind, unit).
"""

CONCEPTS = [
    # Income statement and cash flow (flows)
    ("revenue", "us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax", 1, "flow", "USD"),
    ("revenue", "us-gaap", "Revenues", 2, "flow", "USD"),
    ("revenue", "us-gaap", "SalesRevenueNet", 3, "flow", "USD"),
    ("revenue", "us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax", 4, "flow", "USD"),
    ("gross_profit", "us-gaap", "GrossProfit", 1, "flow", "USD"),
    ("operating_income", "us-gaap", "OperatingIncomeLoss", 1, "flow", "USD"),
    ("net_income", "us-gaap", "NetIncomeLoss", 1, "flow", "USD"),
    ("operating_cash_flow", "us-gaap", "NetCashProvidedByUsedInOperatingActivities", 1, "flow", "USD"),
    ("capex", "us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment", 1, "flow", "USD"),
    ("interest_expense", "us-gaap", "InterestExpense", 1, "flow", "USD"),
    ("interest_expense", "us-gaap", "InterestExpenseNonoperating", 2, "flow", "USD"),
    ("depreciation_amortization", "us-gaap", "DepreciationDepletionAndAmortization", 1, "flow", "USD"),
    ("depreciation_amortization", "us-gaap", "DepreciationAndAmortization", 2, "flow", "USD"),
    # Balance sheet (instants)
    ("assets", "us-gaap", "Assets", 1, "instant", "USD"),
    ("current_assets", "us-gaap", "AssetsCurrent", 1, "instant", "USD"),
    ("current_liabilities", "us-gaap", "LiabilitiesCurrent", 1, "instant", "USD"),
    ("cash", "us-gaap", "CashAndCashEquivalentsAtCarryingValue", 1, "instant", "USD"),
    ("inventory", "us-gaap", "InventoryNet", 1, "instant", "USD"),
    ("equity", "us-gaap", "StockholdersEquity", 1, "instant", "USD"),
    ("equity", "us-gaap",
     "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", 2, "instant", "USD"),
    ("long_term_debt", "us-gaap", "LongTermDebtNoncurrent", 1, "instant", "USD"),
    ("long_term_debt", "us-gaap", "LongTermDebt", 2, "instant", "USD"),
    ("short_term_debt", "us-gaap", "LongTermDebtCurrent", 1, "instant", "USD"),
    ("short_term_debt", "us-gaap", "DebtCurrent", 2, "instant", "USD"),
    # Cover page: shares outstanding as of the cover date, not the period end
    ("shares_outstanding", "dei", "EntityCommonStockSharesOutstanding", 1, "instant", "shares"),
]
