"""manager.py"""
from __future__ import annotations
import os, sys, time, json, secrets, subprocess, threading, uuid
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from functools import wraps
from flask import Flask, request, jsonify, redirect, url_for, session, render_template, flash
from werkzeug.security import generate_password_hash, check_password_hash
import requests
from config_manager import *
import manager_db as db

ROOT=Path(__file__).resolve().parent
CLIENT_RUNTIME=ROOT/'instance'/'clients'
CLIENT_RUNTIME.mkdir(parents=True,exist_ok=True)
_AUTH_KEY_FILE=ROOT/'instance'/'.worker_auth_key'
if not _AUTH_KEY_FILE.exists():
    _AUTH_KEY_FILE.write_text(secrets.token_urlsafe(48),encoding='utf-8')
    try: os.chmod(_AUTH_KEY_FILE,0o600)
    except OSError: pass
app=Flask(__name__)
_SESSION_KEY_FILE=ROOT/'instance'/'.flask_session_key'
if not FLASK_SECRET and not _SESSION_KEY_FILE.exists():
    _SESSION_KEY_FILE.write_text(secrets.token_urlsafe(48),encoding='utf-8')
    try: os.chmod(_SESSION_KEY_FILE,0o600)
    except OSError: pass
app.secret_key=FLASK_SECRET or _SESSION_KEY_FILE.read_text(encoding='utf-8').strip()
app.config['MAX_CONTENT_LENGTH']=256*1024
app.config['PERMANENT_SESSION_LIFETIME']=__import__('datetime').timedelta(days=365)
app.config['SESSION_REFRESH_EACH_REQUEST']=True
app.config['SESSION_COOKIE_HTTPONLY']=True
app.config['SESSION_COOKIE_SAMESITE']='Lax'
app.config['SESSION_COOKIE_SECURE']=os.getenv('SESSION_COOKIE_SECURE','false').lower() in {'1','true','yes','on'}
_workers={}
_workers_lock=threading.RLock()
WORKER_INTERNAL_SECRET=_AUTH_KEY_FILE.read_text(encoding='utf-8').strip()


def _auth_required(fn):
    @wraps(fn)
    def wrapper(*a,**kw):
        if not session.get('admin'): return redirect(url_for('login'))
        return fn(*a,**kw)
    return wrapper

def _internal_headers(): return {'X-Worker-Secret':WORKER_INTERNAL_SECRET}
def _worker_url(client,path): return f'http://127.0.0.1:{client["worker_port"]}{path}'
def _worker_env(client):
    creds=json.loads(client.get('credentials_json') or '{}')
    runtime=CLIENT_RUNTIME/str(client['id']); (runtime/'data').mkdir(parents=True,exist_ok=True); (runtime/'logs').mkdir(parents=True,exist_ok=True); (runtime/'master').mkdir(parents=True,exist_ok=True)
    env=os.environ.copy()
    env.update({
      'HOST':'127.0.0.1','PORT':str(client['worker_port']),
      'WEBHOOK_SECRET':WEBHOOK_SECRET,'WORKER_INTERNAL_SECRET':WORKER_INTERNAL_SECRET,
      'LIVE_TRADING_ENABLED':'true' if LIVE_TRADING_ENABLED else 'false',
      'XTS_CLIENT_ID':client['client_code'],'CLIENT_QUANTITY_LOTS':str(client['quantity_lots']),
      'CLIENT_TARGET_POINTS':str(client['target_points']),
      'XTS_INTERACTIVE_API_KEY':creds['interactive_api_key'],'XTS_INTERACTIVE_API_SECRET':creds['interactive_api_secret'],
      'XTS_MARKET_API_KEY':creds['market_api_key'],'XTS_MARKET_API_SECRET':creds['market_api_secret'],
      'XTS_ROOT':creds.get('xts_root') or XTS_ROOT,'XTS_SOURCE':creds.get('xts_source') or XTS_SOURCE,
      'XTS_PROXY_HOST':creds.get('static_ip_host') or creds.get('proxy_host',''),'XTS_PROXY_PORT':creds.get('static_ip_port') or creds.get('proxy_port','443'),
      'XTS_PROXY_USERNAME':creds.get('static_ip_userid') or creds.get('proxy_username',''),'XTS_PROXY_PASSWORD':creds.get('static_ip_password') or creds.get('proxy_password',''),
      'XTS_PRODUCT_TYPE':creds.get('product_type') or XTS_PRODUCT_TYPE,
      'XTS_TIMEOUT_SECONDS':str(XTS_TIMEOUT_SECONDS),'MARKETABLE_LIMIT_BUFFER':str(MARKETABLE_LIMIT_BUFFER),
      'ORDER_POLL_SECONDS':str(ORDER_POLL_SECONDS),'ORDER_WAIT_SECONDS':str(ORDER_WAIT_SECONDS),
      'DATABASE_PATH':str(MANAGER_DB),'CLIENT_DB_PREFIX':f"client_{int(client['id'])}_",'LOG_DIR':str(runtime/'logs'),
      'MASTER_DATA_DIR':str(runtime/'master'), 'PYTHONUNBUFFERED':'1'
    })
    return env

def _stop_worker(cid):
    client=db.get_client(cid)
    if client:
        st=_status(client)
        if st.get('status') == 'online':
            state=st.get('state') or {}
            if st.get('active_trade') or state.get('state') != 'NEUTRAL' or state.get('status') != 'READY':
                raise RuntimeError('Cannot restart or change this client while a position is open or reconciliation is required. Square off and verify broker-flat first.')
            _worker_call(client,'/internal/shutdown',method='POST',payload={},timeout=3)
            deadline=time.time()+5
            while time.time()<deadline:
                try:
                    if not requests.get(_worker_url(client,'/health'),timeout=0.5).ok: break
                except requests.RequestException: break
                time.sleep(0.1)
        elif client.get('worker_pid'):
            raise RuntimeError('Existing worker status cannot be verified. Do not change credentials/settings until the client worker and broker position are reconciled.')
    proc=_workers.pop(cid,None)
    if proc and proc.poll() is None:
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try: proc.wait(timeout=3)
            except subprocess.TimeoutExpired: proc.kill()
    db.update_client(cid,worker_pid=None,login_status='NOT_LOGGED_IN',login_message='Worker stopped; login required to apply changes')

def _start_worker(client):
    try:
        if requests.get(_worker_url(client,'/health'),timeout=1).ok:
            return _workers.get(client['id'])
    except requests.RequestException:
        pass
    with _workers_lock:
        proc=_workers.get(client['id'])
        if proc and proc.poll() is None:
            deadline=time.time()+45
            while time.time()<deadline and proc.poll() is None:
                try:
                    if requests.get(_worker_url(client,'/health'),timeout=1).ok: return proc
                except requests.RequestException: pass
                time.sleep(.25)
            raise RuntimeError('Existing client worker did not become healthy')
        env=_worker_env(client)
        proc=subprocess.Popen([sys.executable,str(ROOT/'worker_app.py')],cwd=str(ROOT),env=env,stdout=open(CLIENT_RUNTIME/str(client['id'])/'worker.stdout.log','a',encoding='utf-8'),stderr=subprocess.STDOUT,start_new_session=(os.name!='nt'),creationflags=(subprocess.CREATE_NEW_PROCESS_GROUP if os.name=='nt' else 0))
        _workers[client['id']]=proc
        db.update_client(client['id'],worker_pid=proc.pid,login_status='STARTING',login_message='Starting isolated XTS worker')
        deadline=time.time()+45
        while time.time()<deadline:
            if proc.poll() is not None: break
            try:
                r=requests.get(_worker_url(client,'/health'),timeout=1)
                if r.ok: return proc
            except requests.RequestException: pass
            time.sleep(.25)
        raise RuntimeError('Client worker did not become healthy; inspect its worker log')

def _worker_call(client,path,method='GET',payload=None,timeout=3600):
    fn=requests.get if method=='GET' else requests.post
    return fn(_worker_url(client,path),json=payload,headers=_internal_headers(),timeout=timeout)

def _status(client):
    try:
        r=_worker_call(client,'/internal/status',timeout=8)
        if not r.ok: return {'status':'error','message':f'Worker status HTTP {r.status_code}','pnl':None}
        data=r.json(); data['status']='online'; return data
    except Exception as exc: return {'status':'error','message':type(exc).__name__,'pnl':None}

def _readiness(client):
    try:
        r=_worker_call(client,'/internal/readiness',timeout=3)
        if not r.ok: return {}
        return r.json()
    except Exception: return {}

@app.get('/login')
def login():
    if session.get('admin'): return redirect(url_for('index'))
    return render_template('manager_login.html')
@app.post('/login')
def login_post():
    username=request.form.get('username',request.form.get('userid','')).strip()
    password=request.form.get('password','')
    record=db.get_admin(username)
    valid=bool(record and check_password_hash(record['password_hash'],password))
    if not valid:
        flash('Invalid administrator credentials.','error'); return redirect(url_for('login'))
    session.permanent=True; session['admin']=True; session['admin_username']=username
    return redirect(url_for('index'))
@app.get('/logout')
def logout(): session.clear(); return redirect(url_for('login'))
@app.get('/')
@_auth_required
def index():
    if session.get('clients_logged_in'):
        return redirect(url_for('dashboard'))
    clients=db.list_clients()
    return render_template('index.html', clients=clients)

@app.get('/manage-clients')
@_auth_required
def manage_clients():
    return render_template('manage_clients.html', clients=db.list_clients(), admins=db.list_admins())

@app.post('/admins/add')
@_auth_required
def add_admin():
    username=request.form.get('username','').strip(); password=request.form.get('password','')
    try:
        if not username or len(password)<8: raise ValueError('Enter an admin username and a password of at least 8 characters.')
        db.add_admin(username,generate_password_hash(password)); db.log_event('ADMIN_ADDED',username,{})
        flash('Administrator added.','success')
    except Exception as exc: flash(str(exc),'error')
    return redirect(url_for('manage_clients'))

@app.post('/admins/<int:admin_id>/delete')
@_auth_required
def remove_admin(admin_id):
    admins=db.list_admins()
    if len(admins)<=1: flash('At least one administrator must remain.','error')
    else:
        db.delete_admin(admin_id); db.log_event('ADMIN_DELETED',None,{'admin_id':admin_id}); flash('Administrator deleted.','success')
    return redirect(url_for('manage_clients'))

@app.post('/clients/login-enabled')
@_auth_required
def login_enabled_clients():
    clients = [c for c in db.list_clients() if c['enabled']]
    results = []

    def run_login(c):
        try:
            # Starts the worker only if it is not already running.
            _start_worker(c)

            # Check the actual XTS and instrument-master readiness.
            readiness = _readiness(c)

            ready = (
                readiness.get('interactive_login') is True
                and readiness.get('market_login') is True
                and readiness.get('master_ready') is True
            )

            # Retry initialization only if startup was not ready.
            if not ready:
                r = _worker_call(
                    c,
                    '/internal/login',
                    method='POST',
                    payload={},
                    timeout=90
                )

                if r.ok:
                    readiness = _readiness(c)
                    ready = (
                        readiness.get('interactive_login') is True
                        and readiness.get('market_login') is True
                        and readiness.get('master_ready') is True
                    )

            if ready:
                message = 'Both XTS sessions and instrument master are ready'
                db.update_client(
                    c['id'],
                    login_status='LOGGED_IN',
                    login_message=message
                )
            else:
                message = 'XTS login or instrument master is not ready'
                db.update_client(
                    c['id'],
                    login_status='LOGIN_FAILED',
                    login_message=message
                )

            db.log_event(
                'CLIENT_LOGIN',
                c['client_code'],
                {'success': ready}
            )

            return c['client_code'], ready, message

        except Exception as exc:
            message = f'{type(exc).__name__}: {str(exc)}'

            db.update_client(
                c['id'],
                login_status='LOGIN_FAILED',
                login_message=message
            )

            db.log_event(
                'CLIENT_LOGIN',
                c['client_code'],
                {'success': False, 'error': message}
            )

            return c['client_code'], False, message

    with ThreadPoolExecutor(
        max_workers=max(1, min(20, len(clients)))
    ) as pool:
        futures = [pool.submit(run_login, c) for c in clients]

        for future in as_completed(futures):
            results.append(future.result())

    good = sum(1 for _, ok, _ in results if ok)

    session['clients_logged_in'] = True

    flash(
        f'Client login completed: {good} successful out of {len(clients)} enabled clients.',
        'success' if good == len(clients) else 'error'
    )

    return redirect(url_for('dashboard'))

@app.post('/clients/bulk-enable')
@_auth_required
def bulk_enable_clients():
    enabled=request.form.get('enabled')=='1'
    raw_ids=request.form.getlist('client_ids')
    if raw_ids:
        ids=set()
        for raw in raw_ids:
            try: ids.add(int(raw))
            except ValueError: pass
        targets=[c for c in db.list_clients() if c['id'] in ids]
    else:
        targets=db.list_clients()
    for c in targets: db.update_client(c['id'],enabled=int(enabled))
    db.log_event('CLIENTS_BULK_ENABLED',None,{'enabled':enabled,'client_ids':[c['id'] for c in targets]})
    flash(f"{'Enabled' if enabled else 'Disabled'} {len(targets)} client(s).",'success')
    return redirect(url_for('index'))
def _get_worker_history(c):
    """Fetch orders and broker-verified positions from an already-running worker."""
    response = _worker_call(
        c,
        '/internal/history',
        timeout=60
    )

    if not response.ok:
        raise RuntimeError(
            f"Worker history returned HTTP {response.status_code}"
        )

    data = response.json()

    if data.get('status') != 'ok':
        raise RuntimeError('Worker history unavailable')

    return data

def _get_verified_open_position(c, trade_id):
    """
    Return a position only when the worker currently reports it as OPEN
    and its broker quantity matches the expected remaining quantity.
    """
    history = _get_worker_history(c)

    for position in history.get('positions', []):
        if str(position.get('trade_id')) != str(trade_id):
            continue

        if position.get('dashboard_status') != 'OPEN':
            raise ValueError(
                f"Position is {position.get('dashboard_status', 'UNKNOWN')}"
            )

        if not position.get('selectable'):
            raise ValueError('Position is not selectable')

        broker_qty = position.get('broker_net_quantity')
        expected_qty = position.get('expected_quantity')

        if broker_qty is None or expected_qty is None:
            raise ValueError('Broker quantity unavailable')

        if int(broker_qty) != int(expected_qty) or int(broker_qty) <= 0:
            raise ValueError('Broker quantity does not match expected quantity')

        return position

    raise ValueError('Selected position was not found for this client')
@app.get('/dashboard')
@_auth_required
def dashboard():
    clients = db.list_clients()

    rows = []
    all_orders = []
    all_positions = []

    def fetch_client(c):
        try:
            # Ensure the worker is running before requesting its status.
            _start_worker(c)

            runtime = _status(c)

            history = _get_worker_history(c)
            orders = history.get('orders', [])
            positions = history.get('positions', [])
            history_error = None

        except Exception as exc:
            runtime = {
                'status': 'error',
                'message': type(exc).__name__,
                'pnl': None
            }
            orders = []
            positions = []
            history_error = type(exc).__name__

        for order in orders:
            order['client_id'] = c['id']
            order['client_code'] = c['client_code']

        for position in positions:
            position['client_id'] = c['id']
            position['client_code'] = c['client_code']

        return {
            **c,
            'runtime': runtime,
            'orders': orders,
            'positions': positions,
            'history_error': history_error
        }

    with ThreadPoolExecutor(max_workers=max(1, min(20, len(clients)))) as pool:
        futures = [pool.submit(fetch_client, c) for c in clients]

        for future in as_completed(futures):
            try:
                row = future.result()
                rows.append(row)

                all_orders.extend(row['orders'])
                all_positions.extend(row['positions'])

            except Exception:
                continue
    rows.sort(key=lambda x: x['id'])

    all_orders.sort(
        key=lambda x: x.get('created_at') or '',
        reverse=True
    )

    all_positions.sort(
        key=lambda x: x.get('created_at') or '',
        reverse=True
    )

    return render_template(
        'dashboard.html',
        clients=rows,
        orders=all_orders,
        positions=all_positions,
        live=LIVE_TRADING_ENABLED,
        webhook_secret_set=bool(WEBHOOK_SECRET)
    )

@app.post('/clients/add')
@_auth_required
def add_client():
    try:
        code=request.form.get('client_code','').strip().upper()
        lots=int(request.form.get('quantity_lots','1')); target=float(request.form.get('target_points','30'))
        if not code or lots<1 or not (target>0): raise ValueError('Client code, positive lots and positive target are required.')
        creds={k:request.form.get(k,'').strip() for k in ['interactive_api_key','interactive_api_secret','market_api_key','market_api_secret']}
        if not all(creds.values()): raise ValueError('Both Interactive and Market API keys and secrets are required.')
        creds.update({k:request.form.get(k,'').strip() for k in ['xts_root','xts_source','static_ip_host','static_ip_password','static_ip_userid','static_ip_port','proxy_host','proxy_port','proxy_username','proxy_password','product_type']})
        old=db.get_client_by_code(code)
        if old:
            _stop_worker(old['id'])
            db.save_client(code,lots,target,request.form.get('enabled')=='on',json.dumps(creds),old['worker_port'],old['id'])
            flash('Client configuration updated. Restart its worker to apply new credentials/settings.','success')
        else:
            db.save_client(code,lots,target,request.form.get('enabled')=='on',json.dumps(creds),db.next_port())
            flash('Client added. Use Login to initialize its independent XTS sessions.','success')
        db.log_event('CLIENT_SAVED',code,{'lots':lots,'target_points':target})
    except Exception as exc: flash(str(exc),'error')
    return redirect(url_for('index'))

@app.post('/clients/<int:cid>/login')
@_auth_required
def client_login(cid):
    c=db.get_client(cid)
    if not c: return jsonify({'status':'error','message':'Client not found'}),404
    try:
        _start_worker(c)
        r=_worker_call(c,'/internal/login',method='POST',payload={},timeout=90)
        data=r.json()
        ok=r.ok and data.get('status')=='success'
        db.update_client(cid,login_status='LOGGED_IN' if ok else 'LOGIN_FAILED',login_message='Both XTS sessions and master ready' if ok else str(data.get('message') or data.get('login') or 'Login/master initialization failed'))
        db.log_event('CLIENT_LOGIN',c['client_code'],{'success':ok})
        flash(f'{c["client_code"]}: '+('login and master initialization successful' if ok else 'login/master initialization failed'),'success' if ok else 'error')
    except Exception as exc:
        db.update_client(cid,login_status='LOGIN_FAILED',login_message=type(exc).__name__)
        flash(f'{c["client_code"]}: {type(exc).__name__}','error')
    return redirect(url_for('index'))

@app.post('/clients/<int:cid>/settings')
@_auth_required
def update_client_settings(cid):
    c=db.get_client(cid)
    if not c: return redirect(url_for('index'))
    try:
        lots=int(request.form.get('quantity_lots','1')); target=float(request.form.get('target_points','30'))
        if lots<1 or target<=0: raise ValueError('Quantity and target must be positive.')
        _stop_worker(cid)
        db.update_client(cid,quantity_lots=lots,target_points=target)
        db.log_event('CLIENT_SETTINGS_UPDATED',c['client_code'],{'lots':lots,'target_points':target})
        flash('Client quantity and target updated. Restart/login the client worker to apply changes to its next execution.','success')
    except Exception as exc: flash(str(exc),'error')
    return redirect(url_for('index'))


@app.post('/clients/<int:cid>/update')
@_auth_required
def edit_client(cid):
    c=db.get_client(cid)
    if not c: flash('Client not found.','error'); return redirect(url_for('manage_clients'))
    try:
        creds=json.loads(c.get('credentials_json') or '{}')
        fields=['interactive_api_key','interactive_api_secret','market_api_key','market_api_secret','static_ip_host','static_ip_password','static_ip_userid','static_ip_port','xts_root','xts_source','product_type']
        for key in fields:
            value=request.form.get(key,'').strip()
            if value: creds[key]=value
        _stop_worker(cid)
        db.save_client(c['client_code'],c['quantity_lots'],c['target_points'],bool(c['enabled']),json.dumps(creds),c['worker_port'],cid)
        db.log_event('CLIENT_CREDENTIALS_UPDATED',c['client_code'],{})
        flash('Client credentials updated. Login the client again to apply them.','success')
    except Exception as exc: flash(str(exc),'error')
    return redirect(url_for('manage_clients'))

@app.post('/clients/<int:cid>/delete')
@_auth_required
def delete_client(cid):
    c=db.get_client(cid)
    if not c:
        flash('Client not found.','error')
        return redirect(url_for('index'))
    try:
        st=_status(c)
        state=st.get('state') or {}
        if st.get('active_trade') or state.get('state') != 'NEUTRAL' or state.get('status') != 'READY':
            raise RuntimeError('Cannot delete a client with an active position or unresolved reconciliation. Square off and verify broker-flat first.')
        if st.get('status') == 'online':
            _stop_worker(cid)
        db.log_event('CLIENT_DELETED',c['client_code'],{'client_id':cid})
        db.delete_client(cid)
        flash(f"{c['client_code']} deleted. Historical client trading tables remain in the shared database.",'success')
    except Exception as exc:
        flash(str(exc),'error')
    return redirect(url_for('index'))

@app.post('/clients/<int:cid>/toggle')
@_auth_required
def toggle_client(cid):
    c=db.get_client(cid)
    if c: db.update_client(cid,enabled=0 if c['enabled'] else 1); db.log_event('CLIENT_TOGGLED',c['client_code'],{'enabled':not bool(c['enabled'])})
    return redirect(url_for('index'))

@app.post('/clients/<int:cid>/squareoff')
@_auth_required
def squareoff_client(cid):
    c = db.get_client(cid)

    if not c:
        flash('Client not found', 'error')
        return redirect(url_for('index'))

    trade_id = request.form.get('trade_id', '').strip()

    if not trade_id:
        flash('Missing position trade ID. No square-off submitted.', 'error')
        return redirect(url_for('index'))

    try:
        _get_verified_open_position(c, trade_id)

        alert_id = 'DASH-SO-' + uuid.uuid4().hex

        response = _worker_call(
            c,
            '/internal/squareoff',
            'POST',
            {'alert_id': alert_id},
            timeout=3600
        )

        result = response.json()

        db.log_event(
            'CLIENT_SQUAREOFF',
            c['client_code'],
            {
                'trade_id': trade_id,
                'result': result
            }
        )

        if response.ok:
            flash(
                f'{c["client_code"]}: square-off result '
                f'{result.get("status", response.status_code)}',
                'success'
            )
        else:
            flash(
                f'{c["client_code"]}: square-off failed '
                f'{result.get("message", response.status_code)}',
                'error'
            )

    except Exception as exc:
        flash(
            f'{c["client_code"]}: square-off not submitted '
            f'({type(exc).__name__})',
            'error'
        )

    return redirect(url_for('index'))
@app.post('/squareoff-selected')
@_auth_required
def squareoff_selected():

    selected = set()

    for raw in request.form.getlist('positions'):
        try:
            client_id, trade_id = raw.split(':', 1)
            client_id = int(client_id)
            trade_id = trade_id.strip()

            if trade_id:
                selected.add((client_id, trade_id))

        except (ValueError, AttributeError):
            continue

    if not selected:
        flash('No positions selected.', 'error')
        return redirect(url_for('index'))

    def squareoff_position(client_id, trade_id):

        c = db.get_client(client_id)

        if not c:
            return {
                'client_id': client_id,
                'trade_id': trade_id,
                'status': 'error',
                'message': 'Client not found'
            }

        try:
            _get_verified_open_position(c, trade_id)

            alert_id = 'DASH-BULK-SO-' + uuid.uuid4().hex

            response = _worker_call(
                c,
                '/internal/squareoff',
                'POST',
                {'alert_id': alert_id},
                timeout=3600
            )

            try:
                result = response.json()
            except Exception:
                result = {
                    'status': 'error',
                    'message': 'Invalid worker response'
                }

            return {
                'client_id': client_id,
                'client_code': c['client_code'],
                'trade_id': trade_id,
                'http_status': response.status_code,
                'result': result
            }

        except Exception as exc:
            return {
                'client_id': client_id,
                'client_code': c['client_code'],
                'trade_id': trade_id,
                'status': 'error',
                'message': type(exc).__name__
            }

    results = []

    with ThreadPoolExecutor(
        max_workers=max(1, min(10, len(selected)))
    ) as pool:

        futures = [
            pool.submit(squareoff_position, client_id, trade_id)
            for client_id, trade_id in selected
        ]

        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as exc:
                results.append({
                    'status': 'error',
                    'message': type(exc).__name__
                })

    db.log_event(
        'BULK_SQUAREOFF',
        None,
        results
    )

    successful = sum(
        1 for item in results
        if item.get('http_status') == 200
        and item.get('result', {}).get('status') not in ('error', 'failed')
    )

    flash(
        f'Square-off requests processed: {successful} successful '
        f'out of {len(results)} selected positions. '
        f'Check individual results and broker positions.',
        'success' if successful == len(results) else 'error'
    )

    return redirect(url_for('index'))

def _dispatch_alert(data, alert_id, stop):
    targets=[]
    for c in db.list_clients():
        if stop:
            # Always include all configured clients: disabled accounts can still hold risk.
            targets.append(c)
            continue
        if not c['enabled']: continue
        ready=_readiness(c)
        if ready.get('interactive_login') and ready.get('market_login') and ready.get('master_ready'):
            targets.append(c)
    results=[]
    def send(c):
        try:
            if stop: _start_worker(c)
            payload=dict(data); payload['alert_id']=alert_id
            r=requests.post(_worker_url(c,'/webhook'),json=payload,timeout=3600)
            try: body=r.json()
            except Exception: body={'message':'Worker returned non-JSON response'}
            return {'client_code':c['client_code'],'http_status':r.status_code,'result':body}
        except Exception as exc:
            return {'client_code':c['client_code'],'http_status':0,'result':{'status':'error','message':type(exc).__name__}}
    try:
        with ThreadPoolExecutor(max_workers=max(1,min(20,len(targets)))) as pool:
            futures=[pool.submit(send,c) for c in targets]
            for f in as_completed(futures): results.append(f.result())
        db.update_dispatch(alert_id,'COMPLETED',results)
        db.log_event('WEBHOOK_DISPATCH_COMPLETED',None,{'alert_id':alert_id,'signal':data.get('signal'),'clients':results})
    except Exception as exc:
        db.update_dispatch(alert_id,'FAILED',results+[{'error':type(exc).__name__}])
        db.log_event('WEBHOOK_DISPATCH_FAILED',None,{'alert_id':alert_id,'error':type(exc).__name__})


@app.post('/webhook')
def webhook():
    data=request.get_json(silent=True)
    if not isinstance(data,dict): return jsonify({'status':'error','message':'JSON object required'}),400
    if not WEBHOOK_SECRET or not secrets.compare_digest(str(data.get('secret','')),WEBHOOK_SECRET): return jsonify({'status':'error','message':'Unauthorized'}),401
    raw=data.get('signal'); stop=isinstance(raw,str) and raw.strip().upper()=='STOP_HIT'
    if not stop and raw not in (1,'1'): return jsonify({'status':'error','message':'Only BUY signal 1 or STOP_HIT is supported'}),400
    if not stop and str(data.get('option_type','')).upper() not in {'CE','PE'}: return jsonify({'status':'error','message':'option_type must be CE or PE'}),400
    alert_id=str(data.get('alert_id') or ('MC-'+uuid.uuid4().hex))
    if len(alert_id)>128: return jsonify({'status':'error','message':'alert_id must be <=128 characters'}),400
    if not db.claim_dispatch(alert_id,raw):
        return jsonify({'status':'duplicate','alert_id':alert_id,'message':'This alert has already been accepted by the multi-client dispatcher.'}),200
    thread=threading.Thread(target=_dispatch_alert,args=(dict(data),alert_id,stop),daemon=True,name=f'dispatch-{alert_id[:20]}')
    thread.start()
    return jsonify({'status':'accepted','alert_id':alert_id,'message':'Alert accepted for concurrent client dispatch.'}),202

@app.get('/api/clients')
@_auth_required
def api_clients():
    return jsonify([{**c,'runtime':_status(c)} for c in db.list_clients()])

@app.get('/api/dispatches')
@_auth_required
def api_dispatches():
    return jsonify(db.list_dispatches())
