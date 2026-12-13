import csv
from pathlib import Path
from decimal import Decimal
ROOT=Path(__file__).resolve().parents[1]/"data/sample_data"
def rows(batch,entity):
    with (ROOT/batch/f"{entity}.csv").open() as f: return list(csv.DictReader(f))
def test_expected_revenue():
    state={}
    for batch in ("batch_001","batch_002","batch_002","batch_001"):
        for r in rows(batch,"orders"):
            key=(r["order_id"],r["order_line_id"])
            if key not in state or int(r["event_version"])>int(state[key]["event_version"]): state[key]=r
    active=[r for r in state.values() if r["operation"]!="DELETE"]
    assert len(active)==2
    assert sum(Decimal(r["unit_price"])*int(r["quantity"]) for r in active)==Decimal("100.00")
def test_customer_fixture():
    history=[r for b in ("batch_001","batch_002") for r in rows(b,"customers") if r["customer_id"]=="101"]
    assert [(r["city"],r["effective_date"]) for r in history]==[("Toronto","2025-01-01"),("Whitby","2026-12-01")]
