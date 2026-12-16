from pathlib import Path
import os

def test_one_target_per_client_config():
    root=Path(__file__).parents[1]
    cfg=(root/'config.py').read_text(encoding='utf-8')
    engine=(root/'services'/'order_engine.py').read_text(encoding='utf-8')
    assert 'CLIENT_QUANTITY_LOTS' in cfg and 'CLIENT_TARGET_POINTS' in cfg
    assert 'for number, points in enumerate(TARGET_POINTS, start=1)' in engine

def test_shared_database_and_client_table_namespacing(tmp_path, monkeypatch):
    import sys, sqlite3
    root=str(Path(__file__).parents[1]); sys.path.insert(0,root)
    monkeypatch.setenv('DATABASE_PATH',str(tmp_path/'shared.sqlite3'))
    monkeypatch.setenv('CLIENT_DB_PREFIX','client_1_')
    import importlib, config
    import database
    importlib.reload(config); importlib.reload(database)
    database.init_db()
    assert database.claim_alert('a1',1,'NIFTY','CE')
    monkeypatch.setenv('CLIENT_DB_PREFIX','client_2_')
    importlib.reload(database); database.init_db()
    assert database.claim_alert('a1',1,'NIFTY','PE')
    with sqlite3.connect(tmp_path/'shared.sqlite3') as c:
        names={r[0] for r in c.execute("select name from sqlite_master where type='table'")}
    assert 'client_1_alerts' in names and 'client_2_alerts' in names

def test_credentials_are_saved_as_plain_json(tmp_path, monkeypatch):
    import sys, json
    root=str(Path(__file__).parents[1]); sys.path.insert(0,root)
    import manager_db
    monkeypatch.setattr(manager_db,'MANAGER_DB',tmp_path/'shared.sqlite3')
    manager_db.init_db()
    raw=json.dumps({'interactive_api_secret':'example-secret'})
    manager_db.save_client('TEST01',1,30,True,raw,8101)
    row=manager_db.get_client_by_code('TEST01')
    assert json.loads(row['credentials_json'])['interactive_api_secret']=='example-secret'

def test_dispatch_idempotency(tmp_path, monkeypatch):
    import sys
    root=str(Path(__file__).parents[1]); sys.path.insert(0,root)
    import manager_db
    monkeypatch.setattr(manager_db,'MANAGER_DB',tmp_path/'shared.sqlite3')
    manager_db.init_db()
    assert manager_db.claim_dispatch('alert-1',1)
    assert not manager_db.claim_dispatch('alert-1',1)


def test_manager_and_client_records_share_one_sqlite_file(tmp_path, monkeypatch):
    import sys, sqlite3
    root=str(Path(__file__).parents[1]); sys.path.insert(0,root)
    import manager_db, database, config, importlib
    shared=tmp_path/'one.sqlite3'
    monkeypatch.setattr(manager_db,'MANAGER_DB',shared)
    manager_db.init_db()
    monkeypatch.setenv('DATABASE_PATH',str(shared))
    monkeypatch.setenv('CLIENT_DB_PREFIX','client_77_')
    importlib.reload(config)
    importlib.reload(database)
    database.init_db()
    with sqlite3.connect(shared) as c:
        names={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert 'clients' in names and 'client_77_alerts' in names and 'client_77_trading_state' in names
