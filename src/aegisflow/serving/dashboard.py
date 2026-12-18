"""Streamlit Executive Command Center for AegisFlow Supply Chain Risk & AI Copilot."""

from pathlib import Path

import streamlit as st
from dotenv import load_dotenv

from aegisflow.ai_layer.finops import QualityGateBlockedAIError, TokenBudgetExceededError
from aegisflow.ai_layer.rag_rca import answer_root_cause_question
from aegisflow.serving.dashboard_queries import DEFAULT_DB_PATH, load_dashboard_snapshot

load_dotenv()

st.set_page_config(
    page_title="AegisFlow Command Center",
    page_icon="🌐",
    layout="wide",
)


def render_dashboard(db_path: Path = DEFAULT_DB_PATH) -> None:
    """Render the 4-tab AegisFlow Supply Chain Risk, Quality, FinOps & AI Copilot UI."""
    st.title("AegisFlow — Global Supply Chain & Disruption Intelligence")
    st.caption("Hybrid Lakehouse (Redpanda + RustFS Delta + DuckDB + Gemini Grounded RAG)")

    with st.sidebar:
        st.header("Platform Controls")
        if st.button("Refresh Live Snapshot", use_container_width=True):
            st.rerun()
        st.markdown("**Grafana Observability:** `http://localhost:3000`")
        st.markdown("**Redpanda Console:** `http://localhost:8080`")
        st.markdown("**RustFS S3 Console:** `http://localhost:9001`")

    snapshot = load_dashboard_snapshot(db_path=db_path)
    if not snapshot["db_ready"]:
        st.warning(
            f"Database not found at `{db_path}`. Run `make run-dag` first to populate Gold marts."
        )
        return

    hub_scores = snapshot["hub_scores"]
    ship_exposures = snapshot["shipment_exposures"]
    cyber_exposures = snapshot["cyber_exposures"]
    quality_checks = snapshot["quality_checks"]
    finops = snapshot["finops_summary"]

    total_risk_usd = sum(float(h["total_financial_risk_usd"]) for h in hub_scores)
    top_hub = hub_scores[0]["hub_code"] if hub_scores else "N/A"
    top_hub_idx = hub_scores[0]["hub_risk_index"] if hub_scores else 0.0
    gates_ok = all(bool(c["passed"]) for c in quality_checks) if quality_checks else False

    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Highest-Risk Hub", f"{top_hub}", f"Index {top_hub_idx}/100")
    col2.metric("Total Financial Risk", f"${total_risk_usd:,.0f}")
    col3.metric("Exposed Shipments", len({s["shipment_id"] for s in ship_exposures}))
    col4.metric("Cyber BOM Matches", len(cyber_exposures))
    col5.metric(
        "Data Quality Gate",
        "PASS" if gates_ok else "CHECK",
        f"DLQ: {snapshot['dlq_count']}",
    )

    tab_overview, tab_exposures, tab_quality, tab_copilot = st.tabs(
        [
            "Global Risk Map & Hubs",
            "Shipment & Cyber Exposure",
            "Quality, DLQ & AI FinOps",
            "Gemini Grounded RCA Copilot",
        ]
    )

    with tab_overview:
        left, right = st.columns([3, 2])
        with left:
            st.subheader("Live Geospatial Disruptions")
            if snapshot["map_points"]:
                st.map(snapshot["map_points"], latitude="latitude", longitude="longitude")
            else:
                st.info("No geospatial disruptions loaded yet.")
        with right:
            st.subheader("Hub Risk Index (0–100)")
            if hub_scores:
                chart_rows = {h["hub_code"]: h["hub_risk_index"] for h in hub_scores}
                st.bar_chart(chart_rows)
            else:
                st.info("Run `gold_job` to generate `gold_hub_risk_scores`.")

        st.subheader("Global Chokepoint Risk Scorecard")
        st.dataframe(hub_scores, use_container_width=True)

    with tab_exposures:
        st.subheader("Spatial Shipment Blast-Radius Exposure (<= 250 km)")
        st.dataframe(ship_exposures, use_container_width=True)

        st.subheader("Tier-1 Supplier Cyber Software Exposure (CISA KEV)")
        st.dataframe(cyber_exposures, use_container_width=True)

    with tab_quality:
        q_col, f_col = st.columns(2)
        with q_col:
            st.subheader("Latest Quality Circuit Breakers")
            st.dataframe(quality_checks, use_container_width=True)
            st.subheader("Canonical Events by Source")
            st.dataframe(snapshot["event_counts_by_source"], use_container_width=True)

        with f_col:
            st.subheader("AI FinOps Budget Ledger")
            f1, f2, f3 = st.columns(3)
            f1.metric("LLM Calls", finops["total_calls"])
            f2.metric("Tokens Used", f"{finops['total_tokens']:,}")
            f3.metric("Est. Cost (USD)", f"${finops['total_cost_usd']:.5f}")
            st.dataframe(snapshot["finops_calls"], use_container_width=True)

    with tab_copilot:
        st.subheader("Ask AegisFlow Copilot (Grounded in Gold DuckDB Tables)")
        default_q = "Which global hubs have the highest disruption risk right now and why?"
        question = st.text_input("Executive Risk Question", value=default_q)
        if st.button("Run Grounded Root Cause Analysis", type="primary"):
            with st.spinner("Retrieving Gold metrics & querying Gemini..."):
                try:
                    report, tokens = answer_root_cause_question(question, db_path=db_path)
                    st.success(f"Grounded RCA generated ({tokens} tokens)")
                    st.markdown(f"### Executive Summary\n{report.executive_summary}")
                    st.markdown("**Root Causes:**")
                    for cause in report.root_causes:
                        st.markdown(f"- {cause}")
                    st.markdown(
                        f"**Cited Hubs:** `{', '.join(report.cited_hubs)}` | "
                        f"**Cited IDs:** `{', '.join(report.cited_identifiers)}`"
                    )
                    st.markdown("**Recommended Actions:**")
                    for action in report.recommended_actions:
                        st.markdown(f"- {action}")
                except (
                    ValueError,
                    TokenBudgetExceededError,
                    QualityGateBlockedAIError,
                    RuntimeError,
                ) as exc:
                    st.error(f"AI Copilot blocked or unavailable: {exc}")


if __name__ == "__main__":
    render_dashboard()
