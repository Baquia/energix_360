# MÓDULO: FLOTA-CARGA | SUBMÓDULO: CONTROLADOR_FLOTACARGA | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_controlador_flotacarga.py
import json
import math
import time
from functools import wraps
from datetime import datetime, timedelta, timezone

import MySQLdb
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    session,
    redirect,
    url_for,
    request,
    jsonify,
    flash,
    current_app
)

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador,
    parsear_json_lista
)

bp_gestorflota = Blueprint('gestorflota', __name__, url_prefix='/gestor_flota')
bp_controlador_flotacarga = bp_gestorflota


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA FLOTA-CARGA (PAQUETE + ROL GRANULAR)
# ==============================================================================
def _es_solicitud_api_flotacarga():
    return (
        request.path.startswith('/gestor_flota/api/')
        or request.path.startswith('/api/')
        or request.method in ('POST', 'PUT', 'DELETE')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def gestor_flota_required(f):
    """
    Valida en dos capas desacopladas de tipo_empresa:
    1. Capa Inquilino (Plug & Play): Que la empresa tenga activo el paquete SaaS
       'FLOTA-CARGA' (respetando el bypass corporativo de 901811727).
    2. Capa Rol y Permiso Granular:
       - Perfiles directos: controlador_flotacarga, gestor_flotacarga,
         controlador_transportecarga, admin_general.
       - Perfil administrador_operaciones: ÚNICAMENTE si posee habilitado el
         switch granular 'controlador_flotacarga' en su sesión.
       - Perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        # 1. Validación de Paquete SaaS Plug & Play ('FLOTA-CARGA')
        if not empresa_tiene_paquete_activo('FLOTA-CARGA'):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA.'
            if _es_solicitud_api_flotacarga():
                return jsonify(
                    success=False,
                    status='error',
                    error=msg_pkg,
                    message=msg_pkg
                ), 403
            flash(msg_pkg, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        # 2. Validación de Rol Operativo o Permiso Granular de Usuario
        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_corporativos_autorizados = {
            'gerente_bqa',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'admin_general',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga'
        }
        perfiles_directos_autorizados = {
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'admin_general'
        }

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos_autorizados:
            autorizado = True
        elif perfil in perfiles_directos_autorizados:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_flotacarga'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: No cuenta con permisos de Controlador de Flota de Carga.'
            if _es_solicitud_api_flotacarga():
                return jsonify(
                    success=False,
                    status='error',
                    error=msg_rol,
                    message=msg_rol
                ), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


controlador_flotacarga_required = gestor_flota_required


# =========================================================
# HERRAMIENTAS MATEMÁTICAS, CONCURRENCIA Y AUDITORÍA LEY 8
# =========================================================
def calcular_distancia(lat1, lon1, lat2, lon2):
    R = 6371000
    phi1 = math.radians(float(lat1))
    phi2 = math.radians(float(lat2))
    delta_phi = math.radians(float(lat2) - float(lat1))
    delta_lambda = math.radians(float(lon2) - float(lon1))
    a = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return R * c


def _es_error_concurrencia_mysql(exc):
    if isinstance(exc, MySQLdb.OperationalError) and exc.args and exc.args[0] in (1213, 1205):
        return True
    txt = str(exc).lower()
    return ('deadlock' in txt) or ('lock wait timeout' in txt)


def _registrar_auditoria_ctrl_flota(cur, accion, datos_raw, llave_empresa):
    """
    Registra atómicamente cada mutación en registro_operaciones_bqa_one (Ley 8),
    resolviendo usuario, cédula o empresa desde BD si faltaran en sesión.
    """
    datos_limpios = {}
    if isinstance(datos_raw, dict):
        for k, v in datos_raw.items():
            k_low = str(k).lower()
            if k_low in ('password', 'clave', 'usuario_password'):
                datos_limpios[k] = '***PROTEGIDO***'
            elif isinstance(v, str) and (v.startswith('data:image') or len(v) > 4000):
                continue
            else:
                datos_limpios[k] = v
    else:
        datos_limpios['raw'] = str(datos_raw)

    datos_limpios['accion'] = accion
    payload = json.dumps(datos_limpios, ensure_ascii=False, default=str)

    emp_id_str = str(llave_empresa or session.get('empresa_id') or session.get('nit') or '').strip()
    empresa_nom = str(session.get('empresa') or '').strip()
    usuario_nom = str(session.get('nombre') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()
    uid = session.get('usuario_id')

    if (not usuario_nom or not cedula_usr or cedula_usr == 'N/A') and uid and emp_id_str:
        cur.execute(
            "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (uid, emp_id_str)
        )
        row_u = cur.fetchone()
        if row_u:
            if not usuario_nom:
                usuario_nom = str(row_u.get('nombre') if isinstance(row_u, dict) else row_u[0] or '').strip()
            if not cedula_usr or cedula_usr == 'N/A':
                cedula_usr = str(row_u.get('cedula') if isinstance(row_u, dict) else row_u[1] or '').strip()

    if not empresa_nom and emp_id_str:
        cur.execute(
            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (emp_id_str,)
        )
        row_e = cur.fetchone()
        if row_e:
            empresa_nom = str(row_e.get('nombre_comercial') if isinstance(row_e, dict) else row_e[0] or '').strip()

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        empresa_nom or 'Sistema',
        emp_id_str or '0',
        'B_bp_controlador_flotacarga.py',
        'controlador_flotacarga',
        payload,
        usuario_nom or 'Sistema',
        cedula_usr or 'N/A'
    ))


def _asegurar_tablas_monitoreo_flota():
    """
    Verifica una sola vez por proceso (alojando bandera en current_app.config, Ley 2)
    la existencia de las tablas y columnas auxiliares de monitoreo de flota.
    """
    if current_app.config.get('BQA_FLOTACARGA_SCHEMA_READY_V1', False):
        return

    cur = None
    try:
        cur = mysql.connection.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS historial_sesiones_flota (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa INT NOT NULL,
                id_usuario INT NOT NULL,
                placa_vehiculo VARCHAR(20),
                fecha_login DATETIME,
                fecha_logout_manual DATETIME,
                latitud DECIMAL(10, 8),
                longitud DECIMAL(11, 8),
                estado_sesion VARCHAR(20) DEFAULT 'ACTIVA',
                INDEX(id_empresa, id_usuario)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS monitoreo_actividad (
                id_usuario INT PRIMARY KEY,
                ultima_actividad DATETIME
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)
        mysql.connection.commit()

        migraciones = [
            "ALTER TABLE historial_sesiones_flota ADD COLUMN latitud DECIMAL(10, 8), ADD COLUMN longitud DECIMAL(11, 8)",
            "ALTER TABLE empresas ADD COLUMN funcionalidades_operador JSON",
            "ALTER TABLE vehiculos ADD COLUMN odometro_virtual_km DECIMAL(12,2) DEFAULT 0.00"
        ]
        for ddl in migraciones:
            try:
                cur.execute(ddl)
                mysql.connection.commit()
            except Exception:
                mysql.connection.rollback()

        current_app.config['BQA_FLOTACARGA_SCHEMA_READY_V1'] = True
    except Exception as e:
        print(f"Aviso tablas monitoreo flota y BD: {e}")
    finally:
        if cur:
            cur.close()


def _consultar_operadores_en_linea(cur, llave_empresa):
    """
    Consulta aislada por inquilino (Ley 1) de los operadores de flota con sesión
    activa en el día actual y formatea sus marcas de tiempo a Hora Colombia (UTC-5).
    """
    if not llave_empresa:
        return []

    cur.execute("""
        SELECT
            u.id AS id_operador,
            u.nombre AS nombre_operador,
            COALESCE(NULLIF(u.perfil, ''), p.perfil, 'operador_flotacarga') AS perfil,
            IF(ma.ultima_actividad IS NOT NULL AND TIMESTAMPDIFF(SECOND, ma.ultima_actividad, NOW()) <= 300, 1, 0) AS en_linea,
            hs.placa_vehiculo,
            hs.fecha_login,
            hs.fecha_logout_manual,
            hs.latitud,
            hs.longitud
        FROM usuarios u
        LEFT JOIN perfiles p
            ON (u.id_perfil = p.id AND p.nit = u.empresa_id)
        INNER JOIN historial_sesiones_flota hs ON hs.id = (
            SELECT MAX(id) FROM historial_sesiones_flota
            WHERE id_usuario = u.id AND id_empresa = %s AND DATE(fecha_login) = CURDATE()
        )
        LEFT JOIN monitoreo_actividad ma ON ma.id_usuario = u.id
        WHERE u.empresa_id = %s
          AND LOWER(TRIM(COALESCE(NULLIF(u.perfil, ''), p.perfil, ''))) = 'operador_flotacarga'
          AND hs.estado_sesion = 'ACTIVA'
        ORDER BY u.nombre ASC
    """, (llave_empresa, llave_empresa))

    operadores_db = cur.fetchall()

    PLANTA_LAT = 4.4134686
    PLANTA_LNG = -75.1797367

    now_local = datetime.now()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    server_offset = round((now_local - now_utc).total_seconds() / 3600)
    adj_hours = -5 - server_offset

    operadores_en_linea = []
    for op in operadores_db:
        op_dict = dict(op)

        if op_dict.get('fecha_login'):
            op_dict['fecha_login'] = op_dict['fecha_login'] + timedelta(hours=adj_hours)
            op_dict['fecha_login_str'] = op_dict['fecha_login'].strftime('%H:%M:%S')
        else:
            op_dict['fecha_login_str'] = '--:--'

        if op_dict.get('fecha_logout_manual'):
            op_dict['fecha_logout_manual'] = op_dict['fecha_logout_manual'] + timedelta(hours=adj_hours)
            op_dict['fecha_logout_str'] = op_dict['fecha_logout_manual'].strftime('%H:%M:%S')
        else:
            op_dict['fecha_logout_str'] = '--:--'

        op_dict['sitio_logueo'] = "No registrado"
        if op_dict.get('latitud') is not None and op_dict.get('longitud') is not None:
            try:
                dist = calcular_distancia(op_dict['latitud'], op_dict['longitud'], PLANTA_LAT, PLANTA_LNG)
                if dist <= 100:
                    op_dict['sitio_logueo'] = "PLANTA DE PROCESO POLLOS GAR"
                else:
                    op_dict['sitio_logueo'] = f"Lat: {op_dict['latitud']}, Lng: {op_dict['longitud']}"
            except Exception:
                op_dict['sitio_logueo'] = "No registrado"

        operadores_en_linea.append(op_dict)

    return operadores_en_linea


# =========================================================
# RUTAS DEL PANEL ADMINISTRATIVO (HUB CENTRAL FLOTA-CARGA)
# =========================================================
@bp_gestorflota.route('/dashboard')
@login_required_custom
@gestor_flota_required
def dashboard_gestor():
    empresa_id = session.get('empresa_id')
    nit = session.get('nit')
    llave_empresa = str(empresa_id or nit or '').strip()

    # 0. Asegurar esquema una única vez mediante current_app.config (Ley 2)
    _asegurar_tablas_monitoreo_flota()

    # 1. Sincronización en caliente de paquetes, submódulos y feature flags del inquilino
    if llave_empresa:
        cur = None
        try:
            mysql.connection.commit()
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            cur.execute(
                "SELECT submodulos_activos, funcionalidades_operador FROM empresas WHERE nit = %s LIMIT 1",
                (llave_empresa,)
            )
            row = cur.fetchone()
            if row:
                session['submodulos_activos'] = parsear_json_lista(row.get('submodulos_activos'))

                raw_func = row.get('funcionalidades_operador')
                if raw_func is not None and str(raw_func).strip() != '':
                    try:
                        parsed_func = json.loads(raw_func) if isinstance(raw_func, str) else raw_func
                        session['funcionalidades_operador'] = (
                            parsed_func
                            if isinstance(parsed_func, list)
                            else ['registro_paradas', 'captura_odometro_manual']
                        )
                    except Exception:
                        session['funcionalidades_operador'] = ['registro_paradas', 'captura_odometro_manual']
                else:
                    session['funcionalidades_operador'] = ['registro_paradas', 'captura_odometro_manual']

            cur.execute(
                "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
                (llave_empresa,)
            )
            mods_db = [m['modulo'] for m in cur.fetchall() if m.get('modulo')]
            if mods_db:
                session['modulos_activos'] = mods_db
        except Exception as e:
            print(f"Error actualizando variables Plug & Play en sesión: {e}")
        finally:
            if cur:
                cur.close()

    # 2. Consultar operadores logueados, su estado en vivo, vehículo, tiempos y coordenadas (Ley 1 + Ley 5)
    operadores_en_linea = []
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        operadores_en_linea = _consultar_operadores_en_linea(cur, llave_empresa)
    except Exception as e:
        print(f"Error consultando monitoreo de flota: {e}")
    finally:
        if cur:
            cur.close()

    nombre_usuario = session.get('nombre', 'Usuario')

    return render_template(
        'B_modulo_controlador_flotacarga.html',
        nit=llave_empresa,
        empresa=session.get('empresa'),
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        active_module='dashboard',
        operadores_en_linea=operadores_en_linea,
        submodulos_activos=session.get('submodulos_activos', []),
        funcionalidades_operador=session.get('funcionalidades_operador', ['registro_paradas', 'captura_odometro_manual']),
        url_volver_hub='/hub_administracion/dashboard'
    )


# =========================================================
# ENDPOINT DE MONITOREO EN TIEMPO REAL (AJAX - LEYES 1 Y 5)
# =========================================================
@bp_gestorflota.route('/api/flota/monitoreo_realtime')
@login_required_custom
@gestor_flota_required
def monitoreo_realtime():
    llave_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    usuario_id = session.get('usuario_id')

    _asegurar_tablas_monitoreo_flota()

    # 1. Registrar latido del controlador validando pertenencia al inquilino con Retry/Backoff (Leyes 1 y 5)
    if usuario_id and llave_empresa:
        for intento in range(3):
            cur_hb = None
            try:
                cur_hb = mysql.connection.cursor()
                cur_hb.execute("""
                    INSERT INTO monitoreo_actividad (id_usuario, ultima_actividad)
                    SELECT id, NOW() FROM usuarios WHERE id = %s AND empresa_id = %s
                    ON DUPLICATE KEY UPDATE ultima_actividad = NOW()
                """, (usuario_id, llave_empresa))
                mysql.connection.commit()
                break
            except Exception as e_hb:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
                if _es_error_concurrencia_mysql(e_hb) and intento < 2:
                    time.sleep(0.3 * (intento + 1))
                    continue
                break
            finally:
                if cur_hb:
                    cur_hb.close()

    cur = None
    try:
        # Refresco de snapshot InnoDB para lectura en tiempo real (Ley 5)
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        operadores_raw = _consultar_operadores_en_linea(cur, llave_empresa)
        operadores_en_linea = []

        for op_dict in operadores_raw:
            op_dict['perfil_str'] = str(op_dict.get('perfil') or '').replace('_', ' ').title()
            op_dict.pop('fecha_login', None)
            op_dict.pop('fecha_logout_manual', None)
            op_dict.pop('latitud', None)
            op_dict.pop('longitud', None)
            operadores_en_linea.append(op_dict)

        return jsonify({'status': 'success', 'operadores': operadores_en_linea})
    except Exception as e:
        print(f"Error consultando realtime de flota: {e}")
        return jsonify({'status': 'error', 'message': str(e)}), 500
    finally:
        if cur:
            cur.close()


# =========================================================
# ENDPOINT PARA FEATURE FLAGS DEL OPERADOR (LEYES 1, 5 Y 8)
# =========================================================
@bp_gestorflota.route('/api/flota/toggle_feature', methods=['POST'])
@login_required_custom
@gestor_flota_required
def toggle_feature_operador():
    empresa_id = session.get('empresa_id')
    nit = session.get('nit')
    llave_empresa = str(empresa_id or nit or '').strip()
    data = request.get_json(silent=True) or {}
    feature = str(data.get('feature') or '').strip()
    estado = bool(data.get('estado'))

    if not llave_empresa or not feature or len(feature) > 80:
        return jsonify({'status': 'error', 'message': 'Datos inválidos para configuración.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            cur.execute(
                "SELECT funcionalidades_operador FROM empresas WHERE nit = %s FOR UPDATE",
                (llave_empresa,)
            )
            row = cur.fetchone()
            if not row:
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'Empresa no encontrada.'}), 404

            raw_func = row.get('funcionalidades_operador')
            if raw_func is None or str(raw_func).strip() == '':
                func_activas = ['registro_paradas', 'captura_odometro_manual']
            else:
                try:
                    parsed = json.loads(raw_func) if isinstance(raw_func, str) else raw_func
                    func_activas = (
                        list(parsed)
                        if isinstance(parsed, list)
                        else ['registro_paradas', 'captura_odometro_manual']
                    )
                except Exception:
                    func_activas = ['registro_paradas', 'captura_odometro_manual']

            if estado and feature not in func_activas:
                func_activas.append(feature)
            elif not estado and feature in func_activas:
                func_activas.remove(feature)

            json_str = json.dumps(func_activas)
            cur.execute(
                "UPDATE empresas SET funcionalidades_operador = %s WHERE nit = %s",
                (json_str, llave_empresa)
            )

            _registrar_auditoria_ctrl_flota(
                cur,
                'TOGGLE_FEATURE_OPERADOR',
                {
                    'feature': feature,
                    'nuevo_estado': estado,
                    'funcionalidades_activas': func_activas
                },
                llave_empresa
            )

            mysql.connection.commit()

            session.permanent = True
            session['funcionalidades_operador'] = func_activas

            return jsonify({'status': 'success', 'funcionalidades': func_activas}), 200
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Fricción persistente en base de datos al actualizar configuración.'}), 500


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_gestorflota.after_request
def aplicar_cabeceras_anticache_flotacarga(response):
    """
    Garantiza cabeceras HTTP anti-caché en lecturas JSON y vistas HTML del
    Controlador de Flota de Carga para evitar estados obsoletos en monitoreo en vivo.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response