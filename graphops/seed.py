"""Realistic domain seeds for policies, orders, and runnable LangGraph scenarios."""

from __future__ import annotations

from graphops.state import OrderRecord, ScenarioPreset

SEED_POLICIES: list[dict] = [
    {
        "policy_code": "POL-REF-02",
        "title": "Standard Automated Refund Threshold",
        "category": "refund",
        "policy_window_days": 30,
        "auto_limit_cents": 5_000,
        "content": (
            "Orders delivered within 30 calendar days with zero prior refunds in the last 90 days "
            "are eligible for automated refund execution up to $50.00 (5,000 cents). "
            "Requests above $50.00 must pause at the human-in-the-loop approval gate before any "
            "payout is issued to the payment processor."
        ),
    },
    {
        "policy_code": "POL-REF-14",
        "title": "High-Value Refund Dual Control",
        "category": "refund",
        "policy_window_days": 30,
        "auto_limit_cents": 5_000,
        "content": (
            "Any refund or reimbursement exceeding $50.00 requires explicit reviewer approval, "
            "a named operator identifier, and a recorded rationale note. "
            "Reviewers may approve the requested amount, modify the payout up to policy ceilings, "
            "or reject the claim with written appeal guidance."
        ),
    },
    {
        "policy_code": "POL-DMG-08",
        "title": "Damaged Parcel and Carrier Exception",
        "category": "refund",
        "policy_window_days": 14,
        "auto_limit_cents": 5_000,
        "content": (
            "Damaged, crushed, or defective parcels reported within 14 days of delivery qualify for "
            "full item reimbursement or replacement. If the claim exceeds $50.00 or arrives after "
            "the 14-day inspection window, support automation must trigger interrupt() review and "
            "attach carrier delivery timestamps and SKU inspection details."
        ),
    },
    {
        "policy_code": "POL-WIN-06",
        "title": "Late Return Window Escalation",
        "category": "refund",
        "policy_window_days": 30,
        "auto_limit_cents": 5_000,
        "content": (
            "Refund claims submitted more than 30 days after confirmed delivery fall outside the "
            "standard return window. Automated refund execution is blocked regardless of amount. "
            "Operations reviewers may grant a one-time store credit exception after checking "
            "customer tenure and prior dispute history."
        ),
    },
    {
        "policy_code": "POL-SLA-03",
        "title": "SLA-P1-CREDIT Service Downtime Compensation",
        "category": "sla_credit",
        "policy_window_days": 45,
        "auto_limit_cents": 5_000,
        "content": (
            "Verified P1 service outages lasting longer than 30 consecutive minutes qualify Plus, "
            "VIP, and Enterprise accounts for proportional invoice credits. Credits above $50.00 "
            "or any Enterprise-tier SLA adjustment require manual Finance Ops sign-off with "
            "incident reference verification."
        ),
    },
    {
        "policy_code": "POL-VIP-05",
        "title": "VIP and Enterprise Retention Credits",
        "category": "retention",
        "policy_window_days": 60,
        "auto_limit_cents": 7_500,
        "content": (
            "VIP and Enterprise accounts experiencing delivery damage, repeated billing friction, "
            "or unresolved outages may receive goodwill retention credits alongside a primary "
            "refund. Because retention credits combine financial adjustments across ledgers, "
            "automated workflows must route combined payouts through supervisor approval."
        ),
    },
    {
        "policy_code": "POL-DIS-11",
        "title": "Duplicate Charge and Billing Dispute Handling",
        "category": "billing_dispute",
        "policy_window_days": 60,
        "auto_limit_cents": 5_000,
        "content": (
            "Duplicate authorizations and billing disputes must be reconciled against the ledger "
            "before issuing refunds. Enterprise disputes and claims exceeding $50.00 always pause "
            "for human review to prevent double reimbursement alongside an active bank chargeback."
        ),
    },
    {
        "policy_code": "POL-FRD-09",
        "title": "Prior Refund Velocity and Fraud Guard",
        "category": "risk",
        "policy_window_days": 90,
        "auto_limit_cents": 0,
        "content": (
            "Accounts with one or more refunded orders within the preceding 90 days cannot pass "
            "automated refund execution regardless of claim value. Velocity-flagged threads must "
            "pause for manual review, verifying carrier proof and prior ticket resolutions before "
            "authorizing another payout."
        ),
    },
]

SEED_ORDERS: list[OrderRecord] = [
    OrderRecord(
        order_id="ORD-8841",
        customer_name="Elena Vasquez",
        customer_tier="vip",
        total_cents=18_000,
        delivered_days_ago=9,
        status="delivered",
        prior_refunds_90d=0,
        sku_summary="Pro Audio Monitor Kit (2x Studio Speakers)",
        region="US-WEST",
        is_seeded=True,
    ),
    OrderRecord(
        order_id="ORD-9012",
        customer_name="Marcus Chen",
        customer_tier="plus",
        total_cents=3_850,
        delivered_days_ago=5,
        status="delivered",
        prior_refunds_90d=0,
        sku_summary="USB-C Braided Dock Cable + Travel Adapter",
        region="US-EAST",
        is_seeded=True,
    ),
    OrderRecord(
        order_id="ORD-7734",
        customer_name="Hannah Novak",
        customer_tier="standard",
        total_cents=7_400,
        delivered_days_ago=41,
        status="delivered",
        prior_refunds_90d=0,
        sku_summary="Mechanical Keycap Set (PBT Dye-Sub)",
        region="EU-CENTRAL",
        is_seeded=True,
    ),
    OrderRecord(
        order_id="ORD-8120",
        customer_name="David Okonkwo",
        customer_tier="standard",
        total_cents=4_200,
        delivered_days_ago=7,
        status="delivered",
        prior_refunds_90d=2,
        sku_summary="Wireless Ergonomic Trackpad Sleeve",
        region="US-EAST",
        is_seeded=True,
    ),
    OrderRecord(
        order_id="ORD-6509",
        customer_name="Northstar Logistics Inc.",
        customer_tier="enterprise",
        total_cents=12_500,
        delivered_days_ago=12,
        status="disputed",
        prior_refunds_90d=0,
        sku_summary="Annual Fleet Telemetry Seat Add-on (SLA-P1)",
        region="EU-WEST",
        is_seeded=True,
    ),
    OrderRecord(
        order_id="ORD-9401",
        customer_name="Sofia Lindqvist",
        customer_tier="plus",
        total_cents=2_900,
        delivered_days_ago=3,
        status="refunded",
        prior_refunds_90d=1,
        sku_summary="Smart Power Strip (4-Outlet Matter)",
        region="EU-NORTH",
        is_seeded=True,
    ),
    OrderRecord(
        order_id="ORD-9920",
        customer_name="Meridian Cloud Systems",
        customer_tier="enterprise",
        total_cents=125_000,
        delivered_days_ago=6,
        status="delivered",
        prior_refunds_90d=0,
        sku_summary="Enterprise Telemetry Hardware & Support SLA Package",
        region="US-WEST",
        is_seeded=True,
    ),
]

SCENARIO_PRESETS: list[ScenarioPreset] = [
    ScenarioPreset(
        key="high_value_damaged",
        label="Damaged VIP Refund",
        badge="HITL Pause",
        order_id="ORD-8841",
        requested_amount_cents=18_000,
        expected_path="supervisor -> triage -> policy_rag -> tool_lookup -> action_guard -> hitl_pause",
        message=(
            "Order #ORD-8841 arrived damaged on day 9, issue a $180 refund and confirm "
            "VIP retention credit eligibility."
        ),
    ),
    ScenarioPreset(
        key="auto_approved_small",
        label="Auto-Approved Refund",
        badge="Auto Execute",
        order_id="ORD-9012",
        requested_amount_cents=3_850,
        expected_path="supervisor -> triage -> policy_rag -> tool_lookup -> action_guard -> execute -> respond",
        message=(
            "Order #ORD-9012 arrived with a faulty adapter on day 5. Please issue a $38.50 refund."
        ),
    ),
    ScenarioPreset(
        key="late_window_claim",
        label="Outside Return Window",
        badge="Window Breach",
        order_id="ORD-7734",
        requested_amount_cents=7_400,
        expected_path="supervisor -> triage -> policy_rag -> tool_lookup -> action_guard -> hitl_pause",
        message=(
            "Requesting a $74.00 refund for order #ORD-7734 delivered 41 days ago because the "
            "keycap set does not match my layout."
        ),
    ),
    ScenarioPreset(
        key="refund_velocity_flag",
        label="Repeat Refund Velocity",
        badge="Fraud Guard",
        order_id="ORD-8120",
        requested_amount_cents=4_200,
        expected_path="supervisor -> triage -> policy_rag -> tool_lookup -> action_guard -> hitl_pause",
        message=(
            "Please refund $42.00 for order #ORD-8120. The sleeve does not fit my desk setup."
        ),
    ),
    ScenarioPreset(
        key="enterprise_sla_credit",
        label="Enterprise SLA Credit",
        badge="SLA Escalation",
        order_id="ORD-6509",
        requested_amount_cents=12_500,
        expected_path="supervisor -> triage -> policy_rag -> tool_lookup -> [parallel x3] -> risk_aggregator -> action_guard -> hitl_pause -> second_hitl_pause",
        message=(
            "Under SLA-P1-CREDIT, Northstar Logistics requests a $125.00 billing dispute credit "
            "for order #ORD-6509 after yesterday's P1 outage."
        ),
    ),
    ScenarioPreset(
        key="high_value_dual_control",
        label="Dual Control ($1,250)",
        badge="4-Eyes Quorum",
        order_id="ORD-9920",
        requested_amount_cents=125_000,
        expected_path="supervisor -> triage -> policy_rag -> tool_lookup -> [parallel x3] -> risk_aggregator -> action_guard -> hitl_pause -> second_hitl_pause",
        message=(
            "Order #ORD-9920 hardware bundle failed inspection on day 6. Requesting a $1,250.00 "
            "enterprise refund requiring two-stage dual-control approval."
        ),
    ),
]
