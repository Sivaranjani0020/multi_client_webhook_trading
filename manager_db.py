"""manager_db.py"""
"""Persistent client registry stored in the shared trading SQLite database."""
import sqlite3, json
from contextlib import contextmanager
from pathlib import Path
from datetime import datetime, timezone
from config_manager import MANAGER_DB
MANAGER_DB.parent.mkdir(parents=True, exist_ok=True)
@contextmanager
def conn():
    c=sqlite3.connect(MANAGER_DB, timeout=30); c.row_factory=sqlite3.Row; c.execute('PRAGMA journal_mode=WAL')
    try:
        yield c
        c.commit()
    except Exception:
        c.rollback(); raise
    finally:
        c.close()
def init_db():
    with conn() as c:
        c.executescript('''
        CREATE TABLE IF NOT EXISTS clients(
          id INTEGER PRIMARY KEY AUTOINCREMENT, client_code TEXT NOT NULL UNIQUE,
          quantity_lots INTEGER NOT NULL DEFAULT 1, target_points REAL NOT NULL DEFAULT 30,
          enabled INTEGER NOT NULL DEFAULT 1, credentials_json TEXT NOT NULL,
          worker_port INTEGER NOT NULL UNIQUE, worker_pid INTEGER,
          login_status TEXT NOT NULL DEFAULT 'NOT_LOGGED_IN', login_message TEXT,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS admins(
          id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT NOT NULL UNIQUE,
          password_hash TEXT NOT NULL, created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS dispatches(
          alert_id TEXT PRIMARY KEY, signal TEXT NOT NULL, status TEXT NOT NULL,
          results_json TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS admin_events(
          id INTEGER PRIMARY KEY AUTOINCREMENT, event TEXT NOT NULL,
          client_code TEXT, details TEXT, created_at TEXT NOT NULL
        );
        ''')
        cols={r[1] for r in c.execute('PRAGMA table_info(clients)')}
        if 'credentials_json' not in cols:
            c.execute('ALTER TABLE clients ADD COLUMN credentials_json TEXT')
def now(): return datetime.now(timezone.utc).isoformat(timespec='seconds')
def log_event(event, client_code=None, details=None):
    with conn() as c: c.execute('INSERT INTO admin_events(event,client_code,details,created_at) VALUES(?,?,?,?)',(event,client_code,json.dumps(details or {},default=str),now()))
def list_clients():
    with conn() as c: return [dict(r) for r in c.execute('SELECT id,client_code,quantity_lots,target_points,enabled,worker_port,worker_pid,login_status,login_message,created_at,updated_at FROM clients ORDER BY id')]
def get_client(cid):
    with conn() as c:
        r=c.execute('SELECT * FROM clients WHERE id=?',(cid,)).fetchone(); return dict(r) if r else None
def get_client_by_code(code):
    with conn() as c:
        r=c.execute('SELECT * FROM clients WHERE client_code=?',(code,)).fetchone(); return dict(r) if r else None
def save_client(client_code, quantity_lots, target_points, enabled, credentials_json, port, cid=None):
    t=now()
    with conn() as c:
        if cid:
            c.execute('UPDATE clients SET client_code=?,quantity_lots=?,target_points=?,enabled=?,credentials_json=?,updated_at=? WHERE id=?',(client_code,quantity_lots,target_points,int(enabled),credentials_json,t,cid))
        else:
            c.execute('INSERT INTO clients(client_code,quantity_lots,target_points,enabled,credentials_json,worker_port,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)',(client_code,quantity_lots,target_points,int(enabled),credentials_json,port,t,t))
def update_client(cid, **fields):
    allowed={'worker_pid','login_status','login_message','enabled','quantity_lots','target_points','updated_at'}
    f={k:v for k,v in fields.items() if k in allowed}
    if not f: return
    f['updated_at']=now()
    with conn() as c: c.execute('UPDATE clients SET '+','.join(k+'=?' for k in f)+' WHERE id=?',(*f.values(),cid))
def delete_client(cid):
    with conn() as c: c.execute('DELETE FROM clients WHERE id=?',(cid,))
def next_port():
    with conn() as c:
        r=c.execute('SELECT MAX(worker_port) p FROM clients').fetchone(); return max(8100,int(r['p'] or 8100))+1
def events(limit=50):
    with conn() as c: return [dict(r) for r in c.execute('SELECT * FROM admin_events ORDER BY id DESC LIMIT ?', (limit,))]


def claim_dispatch(alert_id, signal):
    t=now()
    with conn() as c:
        try:
            c.execute('INSERT INTO dispatches(alert_id,signal,status,created_at,updated_at) VALUES(?,?,?,?,?)',(alert_id,str(signal),'DISPATCHING',t,t))
            return True
        except sqlite3.IntegrityError:
            return False

def update_dispatch(alert_id, status, results=None):
    with conn() as c:
        c.execute('UPDATE dispatches SET status=?,results_json=?,updated_at=? WHERE alert_id=?',(status,json.dumps(results or [],default=str),now(),alert_id))

def list_dispatches(limit=30):
    with conn() as c:
        rows=[dict(r) for r in c.execute('SELECT * FROM dispatches ORDER BY created_at DESC LIMIT ?', (limit,))]
    for row in rows:
        try: row['results']=json.loads(row.pop('results_json') or '[]')
        except Exception: row['results']=[]
    return rows


def list_admins():
    with conn() as c: return [dict(r) for r in c.execute('SELECT id,username,created_at FROM admins ORDER BY id')]
def get_admin(username):
    with conn() as c:
        r=c.execute('SELECT * FROM admins WHERE username=?',(username,)).fetchone(); return dict(r) if r else None
def add_admin(username, password_hash):
    with conn() as c: c.execute('INSERT INTO admins(username,password_hash,created_at) VALUES(?,?,?)',(username,password_hash,now()))
def delete_admin(admin_id):
    with conn() as c: c.execute('DELETE FROM admins WHERE id=?',(admin_id,))
