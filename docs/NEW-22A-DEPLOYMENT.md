# NEW-22A — Streamlit trade-in capture deployment

## Hosting (verified from repository layout)

The iPad footfall UI is **not** deployed by Mega Dash Railway. It is a **standalone Streamlit app** in `KORepairs/Footfall`:

| Item | Detail |
|------|--------|
| Entry point | `streamlit run app.py` (see `.devcontainer/devcontainer.json`, port **8501**) |
| Typical hosts | **Streamlit Community Cloud** linked to `KORepairs/Footfall`, or a local / LAN iPad bookmark |
| Database | Shared **production PostgreSQL** via Streamlit secrets / env: `DATABASE_URL` or `DB_URL` |
| Mega Dash Railway | Serves React + API only; does **not** redeploy this app when PR #98 merges |

Confirm the live host in Streamlit Cloud (or your internal runbook) before each release.

## Prerequisites (read-only)

Before deploying Footfall NEW-22A, confirm Mega Dash migrations are applied on the **same** PostgreSQL database:

- `115_val01_new22_trade_in_opportunity_capture.sql`
- `116_val01_new22_trade_in_capture_idempotency.sql`

In the Streamlit app: **Admin → Database compatibility (read-only)** should report success.

Or run locally (substitute your isolated URL — never production for writes):

```sh
python -c "
import os, psycopg2
from psycopg2.extras import RealDictCursor
from trade_in_capture import verify_new22_schema
url = os.environ['DATABASE_URL']
conn = psycopg2.connect(url, cursor_factory=RealDictCursor)
with conn.cursor() as cur:
    miss = verify_new22_schema(cur)
print('ok' if not miss else miss)
"
```

## Deploy procedure

1. Merge approved PR on `KORepairs/Footfall` `main`.
2. On Streamlit Cloud (or your host): trigger **Redeploy** / sync from `main`.
3. Verify secrets still provide `DATABASE_URL` (no change required for NEW-22A).
4. Run manual iPad acceptance (see programme NEW-22A checklist).
5. Spot-check Mega Dash Needs Attention — new captures should **not** create bare trade-in rows.

## Rollback

1. Redeploy the previous Footfall commit (Streamlit Cloud: roll back to prior deploy in app history).
2. **Do not** roll back Mega Dash migrations `115`/`116` — React Front Counter and Daily Close depend on them.
3. Opportunity-only rows created under NEW-22A remain valid data; older app versions must not strip `trade_in_enquiry_details`.

## Credentials

Never commit `DATABASE_URL`, Streamlit secrets, or `.env` files. Use the host’s secret store only.