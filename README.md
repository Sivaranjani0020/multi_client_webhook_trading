# Aetram NIFTY Multi-Client Webhook Trading

A separate Flask/Waitress admin dashboard and TradingView webhook dispatcher. It uses the supplied single-client project as the execution reference, but runs **one isolated worker process, one XTS Interactive session, one XTS Market Data session, one client-namespaced trading schema in the shared SQLite database and one instrument-master cache per client**.

> **Live-trading warning:** this application can submit real broker orders. It is delivered with `LIVE_TRADING_ENABLED=false`. The ZIP has not been authenticated against each client's live Aetram credentials and cannot be described as broker-live verified. Keep live trading disabled until you complete the staged tests and verify order/position response fields with Aetram.

## Features

- Administrator login and client management dashboard.
- Client code, quantity in lots (default 1), target points (default 30), enable/disable.
- Separate Interactive API key/secret and Market Data API key/secret for each client.
- Separate per-client process and independent XTS sessions; no client session/token is shared.
- One shared SQLite database for client credentials/configuration, alerts, orders, trades, targets, state and audit events. Trading tables are namespaced per client to prevent cross-account state collisions. Each client has a separate log directory and instrument-master cache.
- BUY alerts dispatched concurrently to every enabled client whose two XTS sessions and master are ready.
- Client-specific lot quantity and one regular target order at the configured option-premium points. The target order quantity is the full entry quantity.
- Individual and bulk square-off routes call the same `STOP_HIT` order-engine flow: cancel pending target order(s), wait for terminal broker statuses, read broker-confirmed net quantity, submit the remaining square-off quantity and reconcile.
- A global TradingView `STOP_HIT` is broadcast to every configured client, including disabled accounts; a client with no active position safely ignores it. This avoids disabling an account from suppressing an exit signal.
- Live P&L is calculated from the worker's option LTP and broker-confirmed net quantity. If broker quantity or quote is uncertain, P&L is shown as unavailable rather than guessed.
- Client API credentials are stored as plain text in the shared SQLite database, as explicitly requested. Protect the host and database file.

## Architecture

```text
TradingView
   |
   v
Manager /webhook (shared webhook secret)
   |
   +---- concurrent dispatch ----> Worker: client A (port 8101)
   |                                  |-- Interactive XTS login A
   |                                  |-- Market Data XTS login A
   |                                  |-- A's master / client_A_* tables
   |
   +---- concurrent dispatch ----> Worker: client B (port 8102)
                                      |-- Interactive XTS login B
                                      |-- Market Data XTS login B
                                      |-- B's master / client_B_* tables
```

The worker processes bind to `127.0.0.1`; only the manager dashboard/webhook is exposed. Do not expose worker ports to the internet.

## Windows / PyCharm setup

1. Extract this ZIP into a new folder. Do not place it inside or over the single-client project.
2. Create and activate a virtual environment:

```powershell
py -m venv .venv
.venv\Scripts\activate
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

3. Generate secrets. Run these commands and copy the outputs into `.env`:

No encryption key is required. Set a strong administrator password and a unique webhook secret in `.env`. You can generate a webhook secret with:

```powershell
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Set a strong `ADMIN_PASSWORD` and a unique `WEBHOOK_SECRET`. Set `SESSION_COOKIE_SECURE=true` when serving the dashboard over HTTPS.

Never commit `.env` or share it in a ZIP. API credentials are stored unencrypted in the SQLite database; restrict file permissions and backups.

4. Start the manager:

```powershell
python main.py
```

Open `http://127.0.0.1:8000/login`.

5. Add each client with its client code, its own Interactive API key/secret, its own Market Data API key/secret, and the proxy details issued for that account. Quantity defaults to 1 lot and target defaults to 30 points. Click Login for each account. A client is eligible for BUY alerts only after both logins and its instrument master are ready.

## AWS / Linux setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
nano .env
python main.py
```

Use the included systemd unit as a template. Set a dedicated service user, absolute `WorkingDirectory`, and `EnvironmentFile`. Restrict access to the dashboard using HTTPS, firewall rules and a reverse proxy. Workers bind only to loopback. The manager and workers need access to the broker's required static-IP proxy.

## TradingView alert payloads

BUY CE:

```json
{"alert_id":"nifty-call-001","secret":"YOUR_WEBHOOK_SECRET","symbol":"NIFTY","signal":1,"option_type":"CE"}
```

BUY PE:

```json
{"alert_id":"nifty-put-001","secret":"YOUR_WEBHOOK_SECRET","symbol":"NIFTY","signal":1,"option_type":"PE"}
```

Global stop:

```json
{"alert_id":"nifty-stop-001","secret":"YOUR_WEBHOOK_SECRET","symbol":"NIFTY","signal":"STOP_HIT"}
```

Use a unique `alert_id` for each genuine event. Reuse the same ID only for retransmission of the same event. Each worker persists its own alert ID in its client-prefixed alerts table, so the same global alert ID can be processed once for each client in the shared database.

## Strategy behaviour

- Futures LTP drives the existing ATM strike calculation and CE/PE offset logic from the supplied reference project.
- Entry quantity = selected option contract's current instrument-master lot size × that client's configured lots.
- One target order per client at average entry fill price + that client's target points; the target quantity is the entire entry quantity.
- Target order is a regular DAY LIMIT SELL order, rounded using the contract tick size.
- Dashboard square-off and TradingView `STOP_HIT` use the existing cancellation/terminal-status/broker-net-position reconciliation flow. They do not blindly sell the configured quantity.
- Each client has its own daily entry lock, strategy state and reconciliation state.
- One client's login failure or order rejection does not stop other clients' workers from processing the alert.

## Important operational notes

- Updating quantity/target stops the worker and requires clicking Login again to start it with the new configuration.
- Updating credentials for an existing client code also stops its worker; click Login again to authenticate with the new credentials.
- Disabling a client blocks new BUY dispatches. It does not suppress a global STOP_HIT.
- The dashboard's Select All and Square Off All actions run the stop sequence independently per selected account. Review each client result and broker position after the operation.
- The manager is the only public Flask dashboard/webhook. It launches private, loopback-only per-client worker processes so each client's XTS session and trading engine remain isolated. The internal worker authentication key is generated automatically in the instance folder; it is not a user-configured secret. The manager currently keeps worker processes running while it is running. After a manager restart, a still-running worker on its assigned port can be reattached through health checks. If a worker has died, click Login to start it again.
- The XTS wrapper and response parsing are inherited from the supplied source. Confirm current Aetram API response shapes, product type, order permissions, static-IP proxy requirements and client code mapping before live execution.
- The included live P&L is open-position P&L based on option LTP × broker-confirmed net quantity; it is not a full realized/day MTM statement and excludes charges unless later extended.
- Configure a unique client code and credentials per account. Do not reuse the same account's credentials across client rows.

## Safety checklist before enabling live orders

1. Keep `LIVE_TRADING_ENABLED=false` while adding clients and validating logins/master downloads.
2. Test worker isolation with at least two non-live/test accounts and verify distinct Interactive and Market Data sessions.
3. Verify each client's order book and net-position API responses independently.
4. Test entry rejection, partial-fill recovery, target acceptance/fill, target cancellation, STOP_HIT, dashboard square-off and bulk square-off.
5. Confirm each target order quantity equals the broker-confirmed entry quantity and that a target fill racing with STOP_HIT cannot create an unintended reverse position.
6. Verify each account's lot size and target points against the live instrument master and intended strategy configuration.
7. Only then consider enabling live orders under a supervised rollout.

## Files

- `manager.py`, `manager_db.py`, `config_manager.py`: public admin app, plain-text client credential registry, concurrent dispatcher and private worker lifecycle.
- `worker_app.py`: isolated per-client webhook and internal management API.
- `services/order_engine.py`, `services/instrument_manager.py`, `xts/`: adapted reference execution logic and XTS integration.
- `instance/clients/<id>/`: generated per-client logs and master cache (not included in the source ZIP). All client trading tables are in the shared `DATABASE_PATH` file.
- `.env.example`: manager-level secrets and safe defaults.

## Admin UI flow

- The administrator login page retains the supplied original login layout.
- After admin authentication, the client list page is the landing page until the common **Login Enabled Clients** action is used.
- Quantity (lots), target points, enable/disable, and bulk select/enable/disable are managed directly on the client list page.
- **Manage Clients** opens the separate page for adding, updating, and deleting client credentials and adding/removing administrator accounts.
- The common client Login action initializes every enabled client's isolated XTS worker concurrently, then opens the trading dashboard.
- The admin browser session is persistent for 365 days. The Flask signing key is generated once under `instance/` and retained across restarts. Explicit Logout clears the session.
- The trading dashboard shows each client's current order/position, broker quantity, LTP, P&L, individual square-off, and selected/all square-off.

New client credential fields are Client Code, Market API Key/Secret, Interactive API Key/Secret, Static IP Host, Static IP Password, Static IP User ID, and Port. Quantity and target are intentionally configured on the main client list page.
