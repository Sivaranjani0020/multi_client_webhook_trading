"""Start the admin dashboard and multi-client webhook dispatcher."""
from manager import app, db, HOST, PORT, ADMIN_USERNAME, ADMIN_PASSWORD, WEBHOOK_SECRET, generate_password_hash
from waitress import serve

if __name__ == "__main__":
    db.init_db()
    if ADMIN_PASSWORD and not db.get_admin(ADMIN_USERNAME):
        db.add_admin(ADMIN_USERNAME, generate_password_hash(ADMIN_PASSWORD))
    if not ADMIN_PASSWORD or not WEBHOOK_SECRET or WEBHOOK_SECRET.startswith("CHANGE_"):
        raise SystemExit("Set ADMIN_PASSWORD and WEBHOOK_SECRET in .env before starting.")
    print(f"Starting multi-client application on port {PORT}")
    print(f"Local URL: http://127.0.0.1:{PORT}")
    print(f"Webhook URL: http://127.0.0.1:{PORT}/webhook")
    print("Server is starting...")
    serve(app, host=HOST, port=PORT, threads=32)
    serve(app, host=HOST, port=PORT, threads=32)
