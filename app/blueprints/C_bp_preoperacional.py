# MÓDULO: FLOTA-CARGA | SUBMÓDULO: PREOPERACIONALES | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/C_bp_preoperacional.py
import os
import io
import hmac
import json
import time
import base64
import smtplib
from functools import wraps
from datetime import datetime, timedelta
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.utils import make_msgid, formatdate

import MySQLdb
import MySQLdb.cursors
from werkzeug.utils import secure_filename
from flask import (
    Blueprint,
    render_template,
    session,
    redirect,
    url_for,
    request,
    jsonify,
    flash,
    send_file,
    current_app
)

# Librerías PDF (Reportes Platypus)
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image as RLImage
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors
from reportlab.lib.units import inch

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador,
    parsear_json_lista,
    normalizar_clave_controlador
)

bp_preoperacional = Blueprint('preoperacional', __name__)


# ==============================================================================
# CONFIGURACIÓN DINÁMICA SMTP Y HELPERS TRANSACCIONALES (LEY 2 Y LEY 5)
# ==============================================================================
def _obtener_config_smtp():
    email_host = os.environ.get("EMAIL_HOST", "smtp.gmail.com").strip()
    try:
        email_port = int(os.environ.get("EMAIL_PORT", "587"))
    except ValueError:
        email_port = 587
    email_user = os.environ.get("EMAIL_USER", "").strip()
    email_pass = os.environ.get("EMAIL_PASS", "").strip()
    email_from = (os.environ.get("EMAIL_FROM") or email_user).strip()
    return {
        "host": email_host,
        "port": email_port,
        "user": email_user,
        "pass": email_pass,
        "from": email_from
    }


def _es_error_concurrencia(err):
    if isinstance(err, MySQLdb.OperationalError) and err.args and err.args[0] in (1213, 1205):
        return True
    txt = str(err).lower()
    return ('1213' in txt) or ('1205' in txt) or ('deadlock' in txt) or ('lock wait timeout' in txt)


def _es_solicitud_api_preop():
    return (
        request.path.startswith('/api/')
        or request.path.endswith('/validar_qr')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def _registrar_auditoria_preop(cur, accion, datos_detalle, empresa_id=None, empresa_nombre=None, usuario_nombre=None, cedula_usr=None):
    """
    Registra atómicamente cada mutación en registro_operaciones_bqa_one (Ley 8),
    resolviendo empresa, usuario y cédula desde BD si faltaran en sesión y
    omitiendo cadenas Base64 pesadas o credenciales.
    """
    emp_id = str(empresa_id or session.get('empresa_id') or session.get('nit') or '0').strip()
    emp_nom = str(empresa_nombre or session.get('empresa') or '').strip()
    usr_nom = str(usuario_nombre or session.get('nombre') or '').strip()
    ced_val = str(cedula_usr or session.get('cedula') or '').strip()
    uid = session.get('usuario_id')

    if (not usr_nom or not ced_val or ced_val == 'N/A') and uid and uid != -1 and emp_id and emp_id != '0':
        cur.execute(
            "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (uid, emp_id)
        )
        row_u = cur.fetchone()
        if row_u:
            if isinstance(row_u, dict):
                if not usr_nom and row_u.get('nombre'):
                    usr_nom = str(row_u['nombre']).strip()
                if (not ced_val or ced_val == 'N/A') and row_u.get('cedula'):
                    ced_val = str(row_u['cedula']).strip()
            else:
                if not usr_nom and len(row_u) > 0 and row_u[0]:
                    usr_nom = str(row_u[0]).strip()
                if (not ced_val or ced_val == 'N/A') and len(row_u) > 1 and row_u[1]:
                    ced_val = str(row_u[1]).strip()

    if not emp_nom and emp_id and emp_id != '0':
        cur.execute(
            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (emp_id,)
        )
        row_e = cur.fetchone()
        if row_e:
            emp_db = row_e.get('nombre_comercial') if isinstance(row_e, dict) else row_e[0]
            if emp_db:
                emp_nom = str(emp_db).strip()

    payload = {'accion': accion}
    if isinstance(datos_detalle, dict):
        for k, v in datos_detalle.items():
            k_low = str(k).lower()
            if 'password' in k_low or 'clave' in k_low or 'token' in k_low:
                payload[k] = '***PROTEGIDO***'
            elif isinstance(v, str) and (v.startswith('data:image') or len(v) > 4000):
                continue
            else:
                payload[k] = v
    else:
        payload['detalle'] = str(datos_detalle)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        emp_nom or 'Sistema',
        emp_id or '0',
        'C_bp_preoperacional.py',
        'preoperacional',
        json.dumps(payload, ensure_ascii=False, default=str),
        usr_nom or 'Operador',
        ced_val or str(uid or 'N/A').strip()
    ))


def _empresa_tiene_flota_activa_resiliente(empresa_id):
    """
    Verifica si el inquilino tiene activo el paquete SaaS 'FLOTA-CARGA' en sesión.
    Para sesiones confinadas de aliados terceros (es_tercero = True / usuario_id = -1)
    donde modulos_activos podría no estar hidratado en sesión, verifica contra BD
    con aislamiento multi-tenant estricto (Ley 1).
    """
    if empresa_tiene_paquete_activo('FLOTA-CARGA') or empresa_tiene_paquete_activo('preoperacional'):
        return True

    emp_str = str(empresa_id or session.get('empresa_id') or session.get('nit') or '').strip()
    if not emp_str:
        return False
    if emp_str == '901811727':
        return True

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute(
            "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
            (emp_str,)
        )
        mods = [str(r.get('modulo') or '').strip().upper() for r in cur.fetchall()]
        if any(m in ('FLOTA-CARGA', 'FLOTA', 'PESV', 'PREOPERACIONAL') for m in mods):
            return True

        cur.execute(
            "SELECT submodulos_activos FROM empresas WHERE nit = %s LIMIT 1",
            (emp_str,)
        )
        row_e = cur.fetchone()
        if row_e:
            subs = [s.upper() for s in parsear_json_lista(row_e.get('submodulos_activos'))]
            if any(s in ('FLOTA-CARGA', 'FLOTA', 'CONTROLADOR_FLOTA', 'OPERADOR_FLOTA', 'PESV', 'PREOPERACIONAL') for s in subs):
                return True
    except Exception:
        return False
    finally:
        if cur:
            cur.close()

    return False


def guardar_foto_odometro(base64_string, empresa_id, placa, sufijo):
    if not base64_string:
        return None
    try:
        placa_segura = secure_filename(str(placa or '').upper().strip()) or 'VEHICULO'
        emp_segura = secure_filename(str(empresa_id or '').strip()) or '0'

        base_dir = os.path.join(
            current_app.root_path,
            'static',
            'uploads',
            'flotacarga',
            'odometros',
            emp_segura,
            placa_segura
        )
        os.makedirs(base_dir, exist_ok=True)

        encoded = base64_string.split(",", 1)[1] if "," in base64_string else base64_string
        data = base64.b64decode(encoded)
        filename = f"ODO_{sufijo}_{int(time.time())}.jpg"
        filepath = os.path.join(base_dir, filename)

        with open(filepath, "wb") as f:
            f.write(data)

        return f"uploads/flotacarga/odometros/{emp_segura}/{placa_segura}/{filename}"
    except Exception as e:
        print(f"Error guardando foto odómetro: {e}")
        return None


def obtener_captura_odometro_manual(cur, empresa_id):
    if not empresa_id:
        return True
    cur.execute(
        "SELECT funcionalidades_operador FROM empresas WHERE nit = %s LIMIT 1",
        (str(empresa_id).strip(),)
    )
    row = cur.fetchone()
    if not row or row.get('funcionalidades_operador') is None or str(row.get('funcionalidades_operador')).strip() == '':
        return True
    raw_func = row['funcionalidades_operador']
    try:
        func_list = json.loads(raw_func) if isinstance(raw_func, str) else raw_func
        if not isinstance(func_list, list):
            return True
        return 'captura_odometro_manual' in func_list
    except Exception:
        return True


def obtener_odometro_virtual_vehiculo(cur, placa, empresa_id):
    if not current_app.config.get('BQA_PREOP_ODO_COL_CHECKED', False):
        cur.execute("SHOW COLUMNS FROM vehiculos LIKE 'odometro_virtual_km'")
        current_app.config['BQA_PREOP_HAS_ODO_VIRTUAL'] = bool(cur.fetchone())
        current_app.config['BQA_PREOP_ODO_COL_CHECKED'] = True

    if not current_app.config.get('BQA_PREOP_HAS_ODO_VIRTUAL', False):
        return 0.0

    cur.execute(
        "SELECT COALESCE(odometro_virtual_km, 0) as odo_virtual FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1",
        (placa, empresa_id)
    )
    row_odo = cur.fetchone()
    return float(row_odo['odo_virtual']) if row_odo and row_odo.get('odo_virtual') is not None else 0.0


# ==============================================================================
# MIDDLEWARES DE AUTORIZACIÓN MULTICAPA (OPERADOR / ALIADO TERCERO / AUDITOR / CRON)
# ==============================================================================
def operador_preoperacional_required(f):
    """
    Protege las vistas móviles de diligenciamiento preoperacional:
    - Permite sesiones confinadas de aliados terceros autenticados por token firmado
      (es_tercero = True / usuario_id = -1) únicamente con placa_prelogueada activa
      y empresa con paquete FLOTA-CARGA habilitado (Ley 3).
    - Permite perfiles internos del paquete FLOTA-CARGA y administrador_operaciones
      con switch granular autorizado.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
        es_tercero = bool(session.get('es_tercero') is True or session.get('usuario_id') == -1)
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()

        if not _empresa_tiene_flota_activa_resiliente(empresa_id):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA.'
            if _es_solicitud_api_preop():
                return jsonify(success=False, status='error', message=msg_pkg), 403
            flash(msg_pkg, 'danger')
            if es_tercero:
                session.clear()
                return redirect(url_for('index'))
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        # Confinamiento estricto para sesiones temporales de aliados terceros (Ley 3)
        if es_tercero:
            placa_tercero = str(session.get('placa_prelogueada') or '').strip()
            if not empresa_id or not placa_tercero or request.path.endswith('/validar_qr'):
                msg_terc = 'Sesión temporal de aliado inválida o fuera del alcance autorizado.'
                if _es_solicitud_api_preop():
                    return jsonify(success=False, status='error', message=msg_terc), 403
                session.clear()
                flash(msg_terc, 'danger')
                return redirect(url_for('index'))
            return f(*args, **kwargs)

        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_corporativos = {
            'gerente_bqa',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'admin_general',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga',
            'operador_flotacarga'
        }
        perfiles_directos = {
            'operador_flotacarga',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga',
            'admin_general'
        }
        switches_flota = (
            'controlador_flotacarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota'
        )

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos:
            autorizado = True
        elif perfil in perfiles_directos:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador(switches_flota):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: No tiene permisos para diligenciar inspecciones preoperacionales de flota.'
            if _es_solicitud_api_preop():
                return jsonify(success=False, status='error', message=msg_rol), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


def auditor_preoperacional_required(f):
    """
    Protege las rutas administrativas de consulta y descarga PDF de preoperacionales:
    - Bloquea estrictamente sesiones temporales de terceros (es_tercero / usuario_id = -1).
    - Exige paquete SaaS 'FLOTA-CARGA' activo en la empresa.
    - Permite controladores directos del paquete FLOTA-CARGA (Flota, PESV,
      Mantenimiento Flota) y administrador_operaciones con switch granular activo.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if session.get('es_tercero') is True or session.get('usuario_id') == -1:
            msg_terc = 'Acceso denegado: Sesión confinada exclusivamente al registro preoperacional.'
            if _es_solicitud_api_preop():
                return jsonify(success=False, status='error', message=msg_terc), 403
            flash(msg_terc, 'danger')
            return redirect(url_for('preoperacional.preoperacional_tc'))

        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        if not empresa_tiene_paquete_activo('FLOTA-CARGA'):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA.'
            if _es_solicitud_api_preop():
                return jsonify(success=False, status='error', message=msg_pkg), 403
            flash(msg_pkg, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_corporativos_audit = {
            'gerente_bqa',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'admin_general',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga'
        }
        perfiles_directos_audit = {
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga',
            'admin_general'
        }
        switches_audit = (
            'controlador_flotacarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota'
        )

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos_audit:
            autorizado = True
        elif perfil in perfiles_directos_audit:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador(switches_audit):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: Se requiere permiso de Controlador de Flota, PESV o Mantenimiento de Flota para auditar preoperacionales.'
            if _es_solicitud_api_preop():
                return jsonify(success=False, status='error', message=msg_rol), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


def cron_token_required(f):
    """
    Middleware de seguridad para endpoints automatizados (Cron Jobs).
    Lee exclusivamente desde variables de entorno (Ley 2: cero tokens quemados)
    o valida sesión activa del Super-Tenant Corporativo 901811727 (Ley 1 y Ley 3).
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        token_esperado = str(
            current_app.config.get('BQA_CRON_TOKEN')
            or os.environ.get('BQA_CRON_TOKEN')
            or ''
        ).strip()
        token_recibido = str(request.args.get('token') or '').strip()

        sesion_corporativa_autorizada = (
            'usuario_id' in session
            and str(session.get('empresa_id') or session.get('nit') or '').strip() == '901811727'
            and str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower() in {
                'gerente_bqa',
                'webmaster',
                'webmaster_admin',
                'webmaster_baqone',
                'admin_general'
            }
        )
        token_valido = bool(
            token_esperado
            and token_recibido
            and hmac.compare_digest(token_recibido, token_esperado)
        )

        if not (sesion_corporativa_autorizada or token_valido):
            return jsonify({"status": "error", "message": "No autorizado"}), 403
        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# 1. RUTAS DEL OPERADOR (DILIGENCIAMIENTO MÓVIL - PAQUETE FLOTA-CARGA)
# ==============================================================================
@bp_preoperacional.route('/preoperacional')
@login_required_custom
@operador_preoperacional_required
def preoperacional_tc():
    placa = session.get("placa_prelogueada")
    empresa_id = str(session.get("empresa_id") or session.get("nit") or "").strip()
    nit_activo = str(session.get("nit") or empresa_id).strip()

    if placa:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            # CANDADO MULTIEMPRESA Y PREVENCIÓN DE DUPLICIDAD DIARIA (LEY 1)
            cur.execute("""
                SELECT 1 FROM inspeccion_preoperacional
                WHERE id_empresa = %s AND placa_vehiculo = %s
                AND fecha_inspeccion = CURDATE() AND vehiculo_aprobado = 1
                LIMIT 1
            """, (empresa_id, placa))

            if cur.fetchone():
                flash("El vehículo ya cuenta con una inspección aprobada el día de hoy.", "info")
                if session.get('es_tercero') or session.get('usuario_id') == -1:
                    return redirect(url_for('validacion_terceros_carga.ingreso_terceros', nit_empresa=nit_activo))
                try:
                    return redirect(url_for('flotacarga.dashboard_operador'))
                except Exception:
                    return redirect(url_for('router_universal', modulo='flota'))

            # CONSULTA DE VEHÍCULO CON AISLAMIENTO MULTI-TENANT ESTRICTO (LEY 1)
            cur.execute("SELECT * FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1", (placa, empresa_id))
            vehiculo = cur.fetchone()

            if vehiculo and session.get("tipo_vehiculo_qr"):
                vehiculo['tipo'] = session.get("tipo_vehiculo_qr")

            if not vehiculo:
                session.pop("placa_prelogueada", None)
                session.pop("tipo_vehiculo_qr", None)
                flash("Vehículo no válido o no pertenece a su empresa.", "danger")
                if session.get('es_tercero') or session.get('usuario_id') == -1:
                    return redirect(url_for('validacion_terceros_carga.ingreso_terceros', nit_empresa=nit_activo))
                return redirect(url_for('preoperacional.preoperacional_tc'))

            captura_odometro_manual = obtener_captura_odometro_manual(cur, empresa_id)

            if captura_odometro_manual:
                cur.execute("""
                    SELECT MAX(km) as ultimo_km FROM (
                        SELECT MAX(kilometraje_evento) as km FROM bitacora_viajes_flotacarga WHERE placa = %s AND id_empresa = %s
                        UNION
                        SELECT MAX(kilometraje_inicial) as km FROM inspeccion_preoperacional WHERE placa_vehiculo = %s AND id_empresa = %s
                        UNION
                        SELECT MAX(km_hora_tanqueo) as km FROM autorizaciones_tanqueo_flota WHERE placa = %s AND id_empresa = %s
                    ) as sub
                """, (placa, empresa_id, placa, empresa_id, placa, empresa_id))
                row_km = cur.fetchone()
                ultimo_km = float(row_km['ultimo_km']) if row_km and row_km['ultimo_km'] is not None else 0.0
            else:
                ultimo_km = obtener_odometro_virtual_vehiculo(cur, placa, empresa_id)

            cur.execute("SELECT id, nombre_ruta FROM rutas WHERE id_empresa = %s ORDER BY nombre_ruta ASC", (empresa_id,))
            rutas_disponibles = cur.fetchall()
        finally:
            cur.close()

        return render_template(
            'C_preoperacional_tc.html',
            vehiculo=vehiculo,
            rutas=rutas_disponibles,
            usuario=session.get('nombre'),
            nombre=session.get('nombre'),
            nombre_conductor=session.get('nombre'),
            nit=nit_activo,
            empresa=session.get('empresa'),
            vista_auditoria=False,
            ultimo_km=round(ultimo_km, 2),
            captura_odometro_manual=captura_odometro_manual,
            url_volver_hub='/hub_administracion/dashboard'
        )

    return render_template(
        'C_preoperacional_tc.html',
        scanner_mode=True,
        nit=nit_activo,
        empresa=session.get('empresa'),
        usuario=session.get('nombre'),
        nombre=session.get('nombre'),
        vista_auditoria=False,
        url_volver_hub='/hub_administracion/dashboard'
    )


@bp_preoperacional.route('/preoperacional/validar_qr', methods=['POST'])
@login_required_custom
@operador_preoperacional_required
def validar_qr():
    data = request.get_json(silent=True) or {}
    placa = (data.get("placa") or "").upper().strip()
    qr_nit = str(data.get("nit") or "").strip()
    tipo_vehiculo_qr = str(data.get("tipo") or "").strip()

    session_nit = str(session.get("empresa_id") or session.get("nit") or "").strip()

    if not placa or not qr_nit:
        return jsonify(success=False, message="Datos de QR incompletos."), 400
    if qr_nit != session_nit:
        return jsonify(success=False, message="Este vehículo pertenece a otra empresa."), 403

    if tipo_vehiculo_qr:
        session["tipo_vehiculo_qr"] = tipo_vehiculo_qr

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        # Aislamiento Multi-Tenant estricto sobre vehículos de carga (Ley 1)
        cur.execute(
            "SELECT placa, empresa, id_empresa FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1",
            (placa, session_nit)
        )
        v = cur.fetchone()

        if not v:
            return jsonify(success=False, message="Vehículo no registrado en su empresa."), 404

        cur.execute("""
            SELECT 1 FROM inspeccion_preoperacional
            WHERE id_empresa = %s AND placa_vehiculo = %s
            AND fecha_inspeccion = CURDATE() AND vehiculo_aprobado = 1
            LIMIT 1
        """, (session_nit, placa))
        inspeccion_hoy = cur.fetchone()
    finally:
        cur.close()

    nuevo_estatus = 'Logueado' if inspeccion_hoy else 'Prelogueado'

    for intento in range(3):
        cur_tx = None
        try:
            cur_tx = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            cur_tx.execute(
                "SELECT placa FROM vehiculos WHERE placa = %s AND id_empresa = %s FOR UPDATE",
                (placa, session_nit)
            )
            cur_tx.execute(
                "UPDATE vehiculos SET estatus = %s WHERE placa = %s AND id_empresa = %s",
                (nuevo_estatus, placa, session_nit)
            )

            if inspeccion_hoy:
                cur_tx.execute("""
                    INSERT INTO historial_sesiones_flota (id_empresa, id_usuario, placa_vehiculo, fecha_login, estado_sesion)
                    VALUES (%s, %s, %s, NOW(), 'ACTIVA')
                """, (session_nit, session.get("usuario_id"), placa))

            _registrar_auditoria_preop(
                cur_tx,
                'VALIDAR_QR_VEHICULO_PREOP',
                {
                    'placa': placa,
                    'nuevo_estatus': nuevo_estatus,
                    'inspeccion_aprobada_hoy': bool(inspeccion_hoy)
                },
                empresa_id=session_nit
            )

            mysql.connection.commit()
            session["placa_prelogueada"] = placa
            break
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.25 * (intento + 1))
                continue
            return jsonify(success=False, message=f"Error verificando vehículo: {str(e)}"), 500
        finally:
            if cur_tx:
                cur_tx.close()

    if inspeccion_hoy:
        try:
            redir = url_for('flotacarga.dashboard_operador')
        except Exception:
            redir = url_for('router_universal', modulo='flota')
    else:
        redir = url_for('preoperacional.preoperacional_tc')

    return jsonify(success=True, message="Vehículo verificado.", redirect_url=redir)


def _despachar_correo_alerta_preop(smtp_cfg, destinatarios, empresa_nombre, placa, nombre_conductor_sesion, novedades_rojas, novedades_amarillas):
    """
    Envía correo de alerta de seguridad vial usando credenciales dinámicas de entorno (Ley 2).
    Retorna (alerta_enviada_int, destinatarios_str_or_none).
    """
    email_host = smtp_cfg.get("host")
    email_port = smtp_cfg.get("port", 587)
    email_user = smtp_cfg.get("user")
    email_pass = smtp_cfg.get("pass")
    email_from = smtp_cfg.get("from") or email_user

    if not destinatarios or not email_user or not email_pass:
        return 0, None

    try:
        destinatarios_str = ", ".join(destinatarios)
        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"🚨 Alerta Preoperacional: Hallazgos en {placa} - {empresa_nombre}"
        msg["From"] = email_from
        msg["To"] = destinatarios_str
        msg["Message-ID"] = make_msgid()
        msg["Date"] = formatdate(localtime=True)
        msg["Reply-To"] = email_from

        items_html = ""
        for nov in novedades_rojas:
            items_html += f"<tr><td style='padding: 8px; border-bottom: 1px solid #eee;'><strong style='color:#c62828;'>CRÍTICO</strong></td><td style='padding: 8px; border-bottom: 1px solid #eee;'>{nov}</td></tr>"
        for nov in novedades_amarillas:
            items_html += f"<tr><td style='padding: 8px; border-bottom: 1px solid #eee;'><strong style='color:#d97706;'>AJUSTE</strong></td><td style='padding: 8px; border-bottom: 1px solid #eee;'>{nov}</td></tr>"

        dictamen_str = 'RECHAZADO (Crítico)' if novedades_rojas else 'CON OBSERVACIONES (Ajuste)'
        color_dictamen = '#c62828' if novedades_rojas else '#d97706'

        html_body = f"""
        <!DOCTYPE html>
        <html>
        <head>
        <style>
            body {{ font-family: Arial, sans-serif; color: #333; line-height: 1.6; }}
            .container {{ max-width: 650px; margin: 20px auto; border: 1px solid #ddd; border-radius: 8px; overflow: hidden; }}
            .header {{ background-color: #d9534f; color: #ffffff; padding: 20px; text-align: center; }}
            .header h2 {{ margin: 0; font-size: 22px; }}
            .content {{ padding: 25px; }}
            .alert-box {{ background-color: #ffebee; color: #c62828; padding: 15px; border-radius: 6px; text-align: center; font-size: 16px; font-weight: bold; margin-bottom: 20px; border-left: 4px solid #c62828; }}
            .info-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 15px; margin-bottom: 20px; }}
            .info-item {{ background: #f9fbfb; padding: 12px; border-radius: 6px; border-left: 3px solid #d9534f; }}
            .info-label {{ font-size: 12px; color: #777; display: block; margin-bottom: 4px; }}
            .info-value {{ font-size: 15px; font-weight: bold; }}
            table {{ width: 100%; border-collapse: collapse; font-size: 14px; margin-top: 15px; }}
            th {{ background-color: #f2f2f2; padding: 10px; text-align: left; color: #555; }}
            .footer {{ background-color: #f4f4f4; color: #777; padding: 15px; text-align: center; font-size: 12px; }}
        </style>
        </head>
        <body>
            <div class="container">
                <div class="header">
                    <h2>⚠️ Alerta de Seguridad Vial</h2>
                </div>
                <div class="content">
                    <div class="alert-box">
                        Se han reportado hallazgos en la inspección preoperacional diaria.
                    </div>
                    <div class="info-grid">
                        <div class="info-item"><span class="info-label">Empresa</span><span class="info-value">{empresa_nombre}</span></div>
                        <div class="info-item"><span class="info-label">Vehículo (Placa)</span><span class="info-value">{placa}</span></div>
                        <div class="info-item"><span class="info-label">Conductor</span><span class="info-value">{nombre_conductor_sesion}</span></div>
                        <div class="info-item"><span class="info-label">Dictamen</span><span class="info-value" style="color: {color_dictamen};">{dictamen_str}</span></div>
                    </div>

                    <h3 style="color: #444; border-bottom: 1px solid #ddd; padding-bottom: 5px;">Detalle de Novedades Reportadas:</h3>
                    <table>
                        <thead>
                            <tr>
                                <th>Nivel de Gravedad</th>
                                <th>Componente Afectado</th>
                            </tr>
                        </thead>
                        <tbody>
                            {items_html}
                        </tbody>
                    </table>
                </div>
                <div class="footer">
                    <p>Reporte automático generado por el Sistema de Auditoría <strong>BQA-ONE / Energix360</strong>.</p>
                </div>
            </div>
        </body>
        </html>
        """
        msg.attach(MIMEText(html_body, "html", "utf-8"))

        if email_port == 465:
            try:
                with smtplib.SMTP_SSL(email_host, 465, timeout=10) as server:
                    server.login(email_user, email_pass)
                    server.sendmail(email_user, destinatarios, msg.as_string())
            except Exception:
                with smtplib.SMTP(email_host, 587, timeout=10) as server:
                    server.starttls()
                    server.login(email_user, email_pass)
                    server.sendmail(email_user, destinatarios, msg.as_string())
        else:
            try:
                with smtplib.SMTP(email_host, email_port, timeout=10) as server:
                    server.starttls()
                    server.login(email_user, email_pass)
                    server.sendmail(email_user, destinatarios, msg.as_string())
            except Exception:
                with smtplib.SMTP_SSL(email_host, 465, timeout=10) as server:
                    server.login(email_user, email_pass)
                    server.sendmail(email_user, destinatarios, msg.as_string())

        return 1, destinatarios_str
    except Exception as e:
        print(f"Error despachando alerta preoperacional: {e}")
        return 0, None


@bp_preoperacional.route('/preoperacional/guardar', methods=['POST'])
@login_required_custom
@operador_preoperacional_required
def guardar_inspeccion():
    placa = session.get("placa_prelogueada")

    if not placa:
        flash("Acceso denegado. No hay vehículo enlazado.", "danger")
        return redirect(url_for('preoperacional.preoperacional_tc'))

    empresa_id = str(session.get("empresa_id") or session.get("nit") or "").strip()
    empresa_nombre = str(session.get("empresa") or "Sistema").strip()
    usuario_id = session.get("usuario_id")

    detalles_novedades_json = request.form.get('detalles_novedades_json', '{}')
    try:
        json.loads(detalles_novedades_json)
    except Exception:
        detalles_novedades_json = '{}'

    estado_llantas_json = request.form.get('estado_llantas_json', '{}')
    try:
        llantas_dict = json.loads(estado_llantas_json)
    except Exception:
        llantas_dict = {}
        estado_llantas_json = '{}'

    foto_conductor_base64 = request.form.get('foto_conductor_base64')
    firma_grafica_base64 = request.form.get('firma_grafica_base64')
    clasificacion_runt = request.form.get('clasificacion_runt_vehiculo', '')

    latitud_raw = request.form.get('latitud', '')
    longitud_raw = request.form.get('longitud', '')
    try:
        latitud = float(latitud_raw) if latitud_raw and latitud_raw.strip() else None
        longitud = float(longitud_raw) if longitud_raw and longitud_raw.strip() else None
    except ValueError:
        latitud = None
        longitud = None

    def get_int(field_name, default=1):
        try:
            val_raw = request.form.get(field_name)
            if val_raw is None or str(val_raw).strip() == '':
                return default
            return int(val_raw)
        except Exception:
            return default

    novedades_rojas = []
    novedades_amarillas = []

    doc_values = {
        'doc_licencia_conduccion': 1,
        'doc_soat_vigente': 1,
        'doc_tecnomecanica_vigente': 1,
        'doc_tarjeta_operacion': 1
    }
    val_cedula = 1
    val_licencia_transito = 1

    fields_inspeccion_html = [
        ('mec_aceite_motor', 'Nivel Aceite de Motor'),
        ('mec_liquido_frenos', 'Líquido de Frenos / Embrague'),
        ('mec_refrigerante', 'Nivel de Refrigerante'),
        ('mec_correas', 'Estado de Correas'),
        ('mec_fugas', 'Fugas Visibles (Aceite/Agua/Aire)'),
        ('mec_direccion', 'Dirección'),
        ('mec_medidor_temperatura_motor', 'Medidor de Temperatura del Motor'),
        ('mec_quinta_rueda', 'Quinta Rueda'),
        ('luc_altas', 'Luces Altas'),
        ('luc_bajas', 'Luces Bajas'),
        ('luc_frenos', 'Luces de Freno (Stop)'),
        ('luc_direccionales', 'Luces Direccionales'),
        ('luc_reversa', 'Luz y Pito de Reversa'),
        ('luc_cocuyos', 'Cocuyos / Delimitadoras'),
        ('lla_tuercas_pernos', 'Tuercas y Espárragos'),
        ('lla_repuesto_operativa', 'Llanta de Repuesto'),
        ('lla_suspension_muelles', 'Suspensión y Muelles'),
        ('fre_pedal_firme', 'Firmeza Pedal de Freno'),
        ('fre_parqueo_mano', 'Freno de Mano'),
        ('fre_presion_aire_manometro', 'Manómetro Aire'),
        ('mec_freno_motor', 'Freno de Motor'),
        ('mec_freno_ahogo', 'Freno de Ahogo'),
        ('fre_juego_direccion', 'Juego de Dirección'),
        ('fre_pito_corneta', 'Pito y Corneta'),
        ('fre_limpiaparabrisas_plumillas', 'Limpiaparabrisas y Plumillas'),
        ('car_estado_estructura', 'Compuertas y Seguros'),
        ('car_compuertas_carpas_amarres', 'Carpas y Amarres'),
        ('car_cinturones_seguridad', 'Cinturones de Seguridad'),
        ('car_espejos_retrovisores', 'Espejos Retrovisores'),
        ('car_vidrio_parabrisas', 'Parabrisas sin Fisuras'),
        ('equ_extintor_10lbs', 'Extintor Vigente'),
        ('equ_tacos_bloqueo', 'Tacos / Cuñas'),
        ('equ_senales_reflectivas', 'Señales Reflectivas'),
        ('equ_cruceta_herramientas', 'Herramientas Básicas'),
        ('equ_botiquin_completo', 'Botiquín Primeros Auxilios')
    ]

    for f_name, clean_label in fields_inspeccion_html:
        val = get_int(f_name)
        if val == 2:
            novedades_amarillas.append(clean_label)
        elif val == 3:
            novedades_rojas.append(clean_label)

    val_luc_altas = get_int('luc_altas')
    val_luc_bajas = get_int('luc_bajas')
    if 3 in (val_luc_altas, val_luc_bajas):
        val_luc_altas_bajas = 3
    elif 2 in (val_luc_altas, val_luc_bajas):
        val_luc_altas_bajas = 2
    elif val_luc_altas == 4 and val_luc_bajas == 4:
        val_luc_altas_bajas = 4
    else:
        val_luc_altas_bajas = 1

    for pos_llanta, datos_llanta in llantas_dict.items():
        if not isinstance(datos_llanta, dict):
            continue
        labrado = datos_llanta.get('labrado', 'operativa')
        nombre_legible = datos_llanta.get('nombre_legible', pos_llanta)
        if labrado == 'lisa':
            novedades_rojas.append(f"Falla Crítica: {nombre_legible} LISA.")
        elif labrado == 'baja':
            novedades_amarillas.append(f"Desgaste: {nombre_legible} BAJO.")

    observaciones = request.form.get('observaciones_hallazgos', '').strip()
    vehiculo_aprobado = 0 if len(novedades_rojas) > 0 else 1
    alerta_resumen = "; ".join(novedades_rojas + novedades_amarillas) if (novedades_rojas or novedades_amarillas) else None

    # Preparación previa fuera del bloqueo pesimista FOR UPDATE para minimizar retención de locks InnoDB (Ley 5)
    alerta_enviada = 0
    alerta_dest = None
    cedula_auditoria = session.get('cedula')
    nombre_conductor_sesion = session.get('nombre')
    ruta_foto_odometro = None
    foto_odo_guardada = False

    cur_prep = None
    try:
        cur_prep = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        if (not cedula_auditoria or not nombre_conductor_sesion) and usuario_id and usuario_id != -1:
            cur_prep.execute(
                "SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
                (usuario_id, empresa_id)
            )
            row_usr = cur_prep.fetchone()
            if row_usr:
                if not cedula_auditoria and row_usr.get('cedula'):
                    cedula_auditoria = row_usr['cedula']
                if not nombre_conductor_sesion and row_usr.get('nombre'):
                    nombre_conductor_sesion = row_usr['nombre']

        cedula_auditoria = str(cedula_auditoria or usuario_id or 'N/A').strip()
        nombre_conductor_sesion = str(nombre_conductor_sesion or 'Operador').strip()

        if novedades_rojas or novedades_amarillas:
            cur_prep.execute(
                "SELECT propiedad FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1",
                (placa, empresa_id)
            )
            veh_info_alerta = cur_prep.fetchone()
            es_propio_alerta = bool(
                veh_info_alerta and str(veh_info_alerta.get('propiedad', '')).strip().lower() == 'propio'
            )

            perfiles_alerta = [
                'controlador_flotacarga',
                'gestor_flotacarga',
                'controlador_transportecarga',
                'controlador_pesv',
                'administrador_operaciones'
            ]
            switches_alerta_req = {'controlador_flotacarga', 'controlador_pesv'}

            if es_propio_alerta:
                perfiles_alerta.extend([
                    'controlador_mantenimiento_flota',
                    'controlador_mantenimiento_flotacarga',
                    'mantenimiento_flotacarga'
                ])
                switches_alerta_req.add('controlador_mantenimiento_flota')

            format_strings = ','.join(['%s'] * len(perfiles_alerta))
            cur_prep.execute(
                f"""
                SELECT email, perfil, modulos_habilitados_usuario
                FROM usuarios
                WHERE empresa_id = %s
                  AND perfil IN ({format_strings})
                  AND email IS NOT NULL AND email != ''
                """,
                [empresa_id] + perfiles_alerta
            )
            correos_destino = []
            for row_c in cur_prep.fetchall():
                correo = str(row_c.get('email') or '').strip()
                if not correo or correo in correos_destino:
                    continue
                perf_c = str(row_c.get('perfil') or '').strip().lower()
                if perf_c == 'administrador_operaciones':
                    mods_c = {
                        normalizar_clave_controlador(m)
                        for m in parsear_json_lista(row_c.get('modulos_habilitados_usuario'))
                        if m
                    }
                    if not mods_c.intersection(switches_alerta_req):
                        continue
                correos_destino.append(correo)

            if correos_destino:
                smtp_cfg = _obtener_config_smtp()
                alerta_enviada, alerta_dest = _despachar_correo_alerta_preop(
                    smtp_cfg,
                    correos_destino,
                    empresa_nombre,
                    placa,
                    nombre_conductor_sesion,
                    novedades_rojas,
                    novedades_amarillas
                )
    except Exception as e_prep:
        print(f"Aviso preparando contexto de inspección preoperacional: {e_prep}")
        cedula_auditoria = str(cedula_auditoria or usuario_id or 'N/A').strip()
        nombre_conductor_sesion = str(nombre_conductor_sesion or 'Operador').strip()
    finally:
        if cur_prep:
            cur_prep.close()

    MAX_RETRIES = 3
    for intento in range(MAX_RETRIES):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            now = datetime.now()
            anio_actual = now.year
            fecha_inspeccion = now.date()
            hora_inspeccion = now.time().strftime("%H:%M:%S")

            # Bloqueo pesimista sobre el vehículo del inquilino (Ley 1 + Ley 5)
            cur.execute(
                "SELECT propiedad FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1 FOR UPDATE",
                (placa, empresa_id)
            )
            veh_info = cur.fetchone()
            if not veh_info:
                mysql.connection.rollback()
                flash("Vehículo no encontrado o no pertenece a su empresa.", "danger")
                return redirect(url_for('preoperacional.preoperacional_tc'))

            # Bloqueo pesimista para asegurar atomicidad del consecutivo anual del inquilino
            if session.get('consecutivo_viaje'):
                consecutivo = session.get('consecutivo_viaje')
            else:
                cur.execute("""
                    SELECT COUNT(*) as total FROM inspeccion_preoperacional
                    WHERE id_empresa = %s AND YEAR(fecha_inspeccion) = %s
                    FOR UPDATE
                """, (empresa_id, anio_actual))
                contador = int((cur.fetchone() or {}).get('total') or 0) + 1
                siglas = "".join([word[0] for word in empresa_nombre.split() if word.isalpha()])[:4].upper() or "BQA"
                consecutivo = f"{siglas}-{anio_actual}-{str(contador).zfill(5)}"

            captura_odometro_manual = obtener_captura_odometro_manual(cur, empresa_id)
            ruta = 'No aplica'

            if captura_odometro_manual:
                kilometraje = float(request.form.get('kilometraje', 0) or 0)
                foto_odo_b64 = request.form.get('foto_odometro_base64')
                if foto_odo_b64 and not foto_odo_guardada:
                    ruta_foto_odometro = guardar_foto_odometro(foto_odo_b64, empresa_id, placa, 'PREOP')
                    foto_odo_guardada = True
            else:
                kilometraje = round(obtener_odometro_virtual_vehiculo(cur, placa, empresa_id), 2)
                ruta_foto_odometro = None

            # --- VALIDACIÓN ANTI-RETROCESO Y DELTA DE KILOMETRAJE (AISLADO POR id_empresa) ---
            cur.execute("""
                SELECT MAX(km) as ultimo_km FROM (
                    SELECT MAX(kilometraje_evento) as km FROM bitacora_viajes_flotacarga WHERE placa = %s AND id_empresa = %s
                    UNION
                    SELECT MAX(kilometraje_inicial) as km FROM inspeccion_preoperacional WHERE placa_vehiculo = %s AND id_empresa = %s
                    UNION
                    SELECT MAX(km_hora_tanqueo) as km FROM autorizaciones_tanqueo_flota WHERE placa = %s AND id_empresa = %s
                ) as sub
            """, (placa, empresa_id, placa, empresa_id, placa, empresa_id))
            row_km = cur.fetchone()
            ultimo_km = float(row_km['ultimo_km']) if row_km and row_km['ultimo_km'] is not None else None

            cur.execute("""
                SELECT kilometraje_acumulado FROM (
                    SELECT kilometraje_acumulado, fecha_hora_inicio as ts FROM bitacora_viajes_flotacarga WHERE placa = %s AND id_empresa = %s AND kilometraje_acumulado IS NOT NULL
                    UNION ALL
                    SELECT kilometraje_acumulado, CONCAT(fecha_inspeccion, ' ', hora_inspeccion) as ts FROM inspeccion_preoperacional WHERE placa_vehiculo = %s AND id_empresa = %s AND kilometraje_acumulado IS NOT NULL
                ) as sub2 ORDER BY ts DESC LIMIT 1
            """, (placa, empresa_id, placa, empresa_id))
            row_acum = cur.fetchone()
            ultimo_acumulado = float(row_acum['kilometraje_acumulado']) if row_acum and row_acum['kilometraje_acumulado'] is not None else 0.0

            kilometraje_recorrido = 0.0
            if ultimo_km is not None:
                if captura_odometro_manual and float(kilometraje) < ultimo_km:
                    mysql.connection.rollback()
                    flash(
                        f"Error de odómetro: El kilometraje ingresado ({kilometraje}) no puede ser menor al último registrado en el sistema ({ultimo_km}).",
                        "danger"
                    )
                    return redirect(url_for('preoperacional.preoperacional_tc'))
                kilometraje_recorrido = max(0.0, float(kilometraje) - ultimo_km)

            nuevo_acumulado = round(ultimo_acumulado + kilometraje_recorrido, 2)

            query = """
                INSERT INTO inspeccion_preoperacional (
                    id_usuario_conductor, id_empresa, consecutivo_anual, fecha_inspeccion, hora_inspeccion,
                    nombre_conductor, placa_vehiculo, tipo_vehiculo, clasificacion_runt_vehiculo, kilometraje_inicial, kilometraje_acumulado, ruta_destino,
                    doc_licencia_conduccion, fecha_vence_licencia, doc_soat_vigente, fecha_vence_soat,
                    doc_tecnomecanica_vigente, fecha_vence_tecnomecanica, doc_tarjeta_operacion, fecha_vence_tarjeta_operacion,
                    doc_cedula, doc_licencia_transito,
                    mec_nivel_aceite_motor, mec_liquido_frenos, mec_liquido_embrague, mec_nivel_refrigerante,
                    mec_estado_correas, mec_ausencia_fugas, mec_direccion, mec_temperatura_motor, mec_freno_motor, mec_freno_ahogo, mec_quinta_rueda,
                    luc_altas_bajas, luc_frenos_stop, luc_direccionales,
                    luc_parqueo_estacionarias, luc_reversa_alarma, luc_delimitadoras_cocuyos,
                    lla_tuercas_pernos, lla_repuesto_operativa, lla_suspension_muelles, fre_pedal_firme, fre_parqueo_mano, fre_presion_aire_manometro,
                    fre_juego_direccion, fre_pito_corneta, fre_limpiaparabrisas_plumillas, car_estado_estructura,
                    car_compuertas_carpas_amarres, car_cinturones_seguridad, car_espejos_retrovisores, car_vidrio_parabrisas,
                    equ_extintor_10lbs, equ_tacos_bloqueo, equ_senales_reflectivas, equ_gato_hidraulico,
                    equ_cruceta_herramientas, equ_botiquin_completo, observaciones_hallazgos,
                    detalles_novedades_json, estado_llantas_json, vehiculo_aprobado,
                    alerta_email_enviada, alerta_destinatario, alerta_resumen_novedades, firma_digital_conductor,
                    foto_conductor_base64, firma_grafica_base64
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
            """
            params = (
                usuario_id, empresa_id, consecutivo, fecha_inspeccion, hora_inspeccion,
                nombre_conductor_sesion, placa, request.form.get('tipo_vehiculo', 'NPR / Turbo'), clasificacion_runt, int(round(kilometraje)), nuevo_acumulado, ruta,
                doc_values['doc_licencia_conduccion'], None, doc_values['doc_soat_vigente'], None, doc_values['doc_tecnomecanica_vigente'], None, doc_values['doc_tarjeta_operacion'], None, val_cedula, val_licencia_transito,
                get_int('mec_aceite_motor'), get_int('mec_liquido_frenos'), get_int('mec_liquido_embrague', get_int('mec_liquido_frenos')), get_int('mec_refrigerante'), get_int('mec_correas'), get_int('mec_fugas'), get_int('mec_direccion'), get_int('mec_medidor_temperatura_motor'), get_int('mec_freno_motor'), get_int('mec_freno_ahogo'), get_int('mec_quinta_rueda'),
                val_luc_altas_bajas, get_int('luc_frenos'), get_int('luc_direccionales'), get_int('luc_parqueo_estacionarias', 1), get_int('luc_reversa'), get_int('luc_cocuyos'),
                get_int('lla_tuercas_pernos'), get_int('lla_repuesto_operativa'), get_int('lla_suspension_muelles'), get_int('fre_pedal_firme'), get_int('fre_parqueo_mano'), get_int('fre_presion_aire_manometro'), get_int('fre_juego_direccion'), get_int('fre_pito_corneta'), get_int('fre_limpiaparabrisas_plumillas'),
                get_int('car_estado_estructura'), get_int('car_compuertas_carpas_amarres'), get_int('car_cinturones_seguridad'), get_int('car_espejos_retrovisores'), get_int('car_vidrio_parabrisas'),
                get_int('equ_extintor_10lbs'), get_int('equ_tacos_bloqueo'), get_int('equ_senales_reflectivas'), get_int('equ_gato_hidraulico', 1), get_int('equ_cruceta_herramientas'), get_int('equ_botiquin_completo'),
                observaciones, detalles_novedades_json, estado_llantas_json, vehiculo_aprobado, alerta_enviada, alerta_dest, alerta_resumen, f"HASH-AUDIT-{cedula_auditoria}", foto_conductor_base64, firma_grafica_base64
            )
            cur.execute(query, params)

            # Auditoría Global BQA-ONE atómica (Ley 8)
            _registrar_auditoria_preop(
                cur,
                'REGISTRAR_PREOPERACIONAL',
                {
                    'placa': placa,
                    'consecutivo': consecutivo,
                    'modo_odometro': 'MANUAL' if captura_odometro_manual else 'VIRTUAL_GPS',
                    'kilometraje_inicial': kilometraje,
                    'ultimo_kilometraje': ultimo_km,
                    'kilometraje_acumulado_delta': kilometraje_recorrido,
                    'ruta_foto_odometro': ruta_foto_odometro,
                    'vehiculo_aprobado': vehiculo_aprobado
                },
                empresa_id=empresa_id,
                empresa_nombre=empresa_nombre,
                usuario_nombre=nombre_conductor_sesion,
                cedula_usr=cedula_auditoria
            )

            es_vehiculo_tercero = (
                session.get('es_tercero') is True
                or session.get('usuario_id') == -1
                or str(veh_info.get('propiedad', '')).strip().lower() == 'tercero'
            )

            cur.execute("UPDATE vehiculos SET estatus = 'Logueado' WHERE placa = %s AND id_empresa = %s", (placa, empresa_id))

            if es_vehiculo_tercero:
                mysql.connection.commit()

                # Destrucción limpia del confinamiento temporal de tercero tras finalizar (Ley 3)
                session.pop('placa_prelogueada', None)
                session.pop('es_tercero', None)
                session.pop('usuario_id', None)
                session.pop('nombre', None)
                session.pop('perfil', None)
                session.pop('tipo_vehiculo_qr', None)

                return redirect(url_for('validacion_terceros_carga.exito_preoperacional', consecutivo=consecutivo, placa=placa))

            cur.execute("""
                INSERT INTO historial_sesiones_flota (id_empresa, id_usuario, placa_vehiculo, fecha_login, estado_sesion, latitud, longitud)
                VALUES (%s, %s, %s, NOW(), 'ACTIVA', %s, %s)
            """, (empresa_id, usuario_id, placa, latitud, longitud))
            mysql.connection.commit()

            flash(f"La inspección se ha registrado y auditado (Selfie + Firma). Consecutivo: {consecutivo}", "success")
            session.pop('tipo_vehiculo_qr', None)
            try:
                return redirect(url_for('flotacarga.dashboard_operador'))
            except Exception:
                return redirect(url_for('router_universal', modulo='flota'))

        except Exception as e:
            mysql.connection.rollback()
            print(f"Error en guardar_inspeccion: {e}")

            if _es_error_concurrencia(e):
                if intento < MAX_RETRIES - 1:
                    time.sleep(0.5 * (intento + 1))
                    continue
                flash("Hay un alto volumen de registros en este instante. Por favor, espera 3 segundos y vuelve a intentarlo.", "warning")
            elif hasattr(e, 'args') and len(e.args) > 0 and e.args[0] == 1062:
                flash("El registro o consecutivo ya se encuentra procesado en el sistema. Intente nuevamente.", "warning")
            else:
                flash("Ocurrió una interrupción temporal al procesar la solicitud. Por favor, verifica los datos e intenta nuevamente.", "danger")

            return redirect(url_for('preoperacional.preoperacional_tc'))
        finally:
            if cur:
                try:
                    cur.close()
                except Exception:
                    pass

    return redirect(url_for('preoperacional.preoperacional_tc'))


# ==============================================================================
# 2. RUTAS DEL CONTROLADOR (AUDITORÍA Y DESCARGA PDF DE PREOPERACIONALES)
# ==============================================================================
@bp_preoperacional.route('/preoperacionales/auditoria')
@login_required_custom
@auditor_preoperacional_required
def historial_preoperacionales():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_activo = str(session.get('nit') or empresa_id).strip()

    fecha_inicio = request.args.get('fecha_inicio', (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d'))
    fecha_fin = request.args.get('fecha_fin', datetime.now().strftime('%Y-%m-%d'))
    placa_filtro = request.args.get('placa', 'todas')

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("SELECT DISTINCT placa FROM vehiculos WHERE id_empresa = %s ORDER BY placa ASC", (empresa_id,))
        vehiculos_historicos = cur.fetchall()

        query = """
            SELECT id_inspeccion, consecutivo_anual, fecha_inspeccion, hora_inspeccion,
                   placa_vehiculo, nombre_conductor, vehiculo_aprobado
            FROM inspeccion_preoperacional
            WHERE id_empresa = %s AND fecha_inspeccion BETWEEN %s AND %s
        """
        params = [empresa_id, fecha_inicio, fecha_fin]

        if placa_filtro and placa_filtro != 'todas':
            query += " AND placa_vehiculo = %s"
            params.append(placa_filtro)

        query += " ORDER BY fecha_inspeccion DESC, hora_inspeccion DESC"

        cur.execute(query, tuple(params))
        inspecciones = cur.fetchall()
    finally:
        cur.close()

    nombre_usr = session.get('nombre', 'Usuario')
    return render_template(
        'C_preoperacional_tc.html',
        nit=nit_activo,
        empresa=session.get('empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        vista_auditoria=True,
        inspecciones=inspecciones,
        vehiculos_historicos=vehiculos_historicos,
        filtros={'fecha_inicio': fecha_inicio, 'fecha_fin': fecha_fin, 'placa': placa_filtro},
        url_volver_herramientas='/gestor_flota/hub_herramientas/',
        url_volver_hub='/hub_administracion/dashboard'
    )


@bp_preoperacional.route('/preoperacionales/pdf/<consecutivo>', methods=['GET'])
@login_required_custom
@auditor_preoperacional_required
def descargar_preoperacional_pdf(consecutivo):
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    empresa_nombre = session.get('empresa') or 'Empresa'
    nit_empresa = str(session.get('nit') or empresa_id).strip()

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT * FROM inspeccion_preoperacional WHERE consecutivo_anual = %s AND id_empresa = %s LIMIT 1",
            (consecutivo, empresa_id)
        )
        insp = cur.fetchone()
    finally:
        cur.close()

    if not insp:
        flash("Error: Inspección no encontrada o no pertenece a tu empresa.", "danger")
        return redirect(url_for('preoperacional.historial_preoperacionales'))

    buffer = io.BytesIO()
    doc = SimpleDocTemplate(buffer, pagesize=letter, rightMargin=30, leftMargin=30, topMargin=30, bottomMargin=30)
    story = []
    styles = getSampleStyleSheet()

    title_style = ParagraphStyle('DocTitle', parent=styles['Heading1'], fontSize=14, textColor=colors.HexColor('#015249'), alignment=1, spaceAfter=10)
    sub_title_style = ParagraphStyle('SubTitle', parent=styles['Heading2'], fontSize=11, textColor=colors.HexColor('#015249'), spaceAfter=5, spaceBefore=10)
    cell_style = ParagraphStyle('CellText', parent=styles['Normal'], fontSize=8, leading=10)
    cell_bold = ParagraphStyle('CellBold', parent=styles['Normal'], fontSize=8, leading=10, fontName='Helvetica-Bold')

    base_dir = os.path.abspath(os.path.dirname(__file__))
    static_dir = os.path.join(base_dir, '..', 'static')
    logo_cliente_path = os.path.join(static_dir, f'logo_{nit_empresa}.PNG')
    if not os.path.exists(logo_cliente_path):
        logo_cliente_path = os.path.join(static_dir, f'logo_{nit_empresa}.png')
    logo_app_path = os.path.join(static_dir, 'logo_energix360.png')

    img_cliente = RLImage(logo_cliente_path, width=1.5 * inch, height=0.5 * inch, kind='proportional') if os.path.exists(logo_cliente_path) else Paragraph(empresa_nombre, cell_bold)
    img_app = RLImage(logo_app_path, width=1.5 * inch, height=0.5 * inch, kind='proportional') if os.path.exists(logo_app_path) else Paragraph("BQA-ONE", cell_bold)

    t_logos = Table([[img_cliente, img_app]], colWidths=[270, 270])
    t_logos.setStyle(TableStyle([('ALIGN', (0, 0), (0, 0), 'LEFT'), ('ALIGN', (1, 0), (1, 0), 'RIGHT'), ('VALIGN', (0, 0), (-1, -1), 'MIDDLE')]))
    story.append(t_logos)
    story.append(Spacer(1, 10))

    story.append(Paragraph("<b>INSPECCIÓN PREOPERACIONAL DETALLADA - SEGURIDAD VIAL</b>", title_style))

    dictamen_texto = "APROBADO (OPERATIVO)" if insp['vehiculo_aprobado'] == 1 else "ALERTA (CRÍTICA)"
    color_dictamen = colors.HexColor('#d1fae5') if insp['vehiculo_aprobado'] == 1 else colors.HexColor('#fee2e2')

    meta_data = [
        [Paragraph("<b>Consecutivo:</b>", cell_style), Paragraph(consecutivo, cell_bold), Paragraph("<b>Fecha / Hora:</b>", cell_style), Paragraph(f"{insp['fecha_inspeccion']} {insp['hora_inspeccion']}", cell_style)],
        [Paragraph("<b>Placa Vehículo:</b>", cell_style), Paragraph(str(insp['placa_vehiculo']).upper(), cell_bold), Paragraph("<b>Conductor:</b>", cell_style), Paragraph(str(insp.get('nombre_conductor') or ''), cell_style)],
        [Paragraph("<b>Kilometraje:</b>", cell_style), Paragraph(str(insp.get('kilometraje_inicial') or ''), cell_style), Paragraph("<b>Ruta:</b>", cell_style), Paragraph(str(insp.get('ruta_destino') or ''), cell_style)],
        [Paragraph("<b>DICTAMEN:</b>", cell_style), Paragraph(f"<b>{dictamen_texto}</b>", cell_bold), "", ""]
    ]
    t_meta = Table(meta_data, colWidths=[100, 170, 100, 170])
    t_meta.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, -1), colors.HexColor('#f9fafb')), ('BACKGROUND', (1, 3), (1, 3), color_dictamen),
        ('BOX', (0, 0), (-1, -1), 1, colors.HexColor('#e5e7eb')), ('INNERGRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
        ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'), ('TOPPADDING', (0, 0), (-1, -1), 4), ('BOTTOMPADDING', (0, 0), (-1, -1), 4), ('SPAN', (1, 3), (3, 3))
    ]))
    story.append(t_meta)

    def get_estado_html(valor, es_doc=False):
        if es_doc:
            return "<font color='#16a34a'><b>AL DÍA / PORTA</b></font>" if valor == 1 else "<font color='#dc2626'><b>FALTANTE / VENCIDO</b></font>"
        if valor == 1:
            return "<font color='#16a34a'>Operativo</font>"
        elif valor == 2:
            return "<font color='#d97706'><b>Ajuste</b></font>"
        elif valor == 3:
            return "<font color='#dc2626'><b>Crítico</b></font>"
        elif valor == 4:
            return "<font color='#6b7280'><b>N/A</b></font>"
        return "N/A"

    alias_novedades = {
        'mec_nivel_aceite_motor': ['mec_nivel_aceite_motor', 'mec_aceite_motor'],
        'mec_nivel_refrigerante': ['mec_nivel_refrigerante', 'mec_refrigerante'],
        'mec_estado_correas': ['mec_estado_correas', 'mec_correas'],
        'mec_ausencia_fugas': ['mec_ausencia_fugas', 'mec_fugas'],
        'mec_temperatura_motor': ['mec_temperatura_motor', 'mec_medidor_temperatura_motor'],
        'luc_altas_bajas': ['luc_altas_bajas', 'luc_altas', 'luc_bajas'],
        'luc_frenos_stop': ['luc_frenos_stop', 'luc_frenos'],
        'luc_reversa_alarma': ['luc_reversa_alarma', 'luc_reversa'],
        'luc_delimitadoras_cocuyos': ['luc_delimitadoras_cocuyos', 'luc_cocuyos']
    }

    checklist_config = [
        ("DOCUMENTACIÓN LEGAL", True, [
            ('doc_cedula', 'Cédula de Ciudadanía'),
            ('doc_licencia_conduccion', 'Licencia de Conducción'),
            ('doc_licencia_transito', 'Licencia de Tránsito (Propiedad)'),
            ('doc_soat_vigente', 'SOAT Vigente'),
            ('doc_tecnomecanica_vigente', 'Revisión Tecnomecánica'),
            ('doc_tarjeta_operacion', 'Tarjeta de Operación')
        ]),
        ("CONDICIONES MECÁNICAS BÁSICAS", False, [
            ('mec_nivel_aceite_motor', 'Nivel Aceite Motor'),
            ('mec_liquido_frenos', 'Líquido de Frenos/Embrague'),
            ('mec_nivel_refrigerante', 'Nivel de Refrigerante'),
            ('mec_estado_correas', 'Estado de Correas'),
            ('mec_ausencia_fugas', 'Ausencia Fugas (Aceite/Agua/Aire)'),
            ('mec_direccion', 'Dirección'),
            ('mec_temperatura_motor', 'Medidor de temperatura del Motor'),
            ('mec_quinta_rueda', 'Quinta Rueda')
        ]),
        ("SISTEMA DE LUCES", False, [
            ('luc_altas_bajas', 'Luces Altas y Bajas'), ('luc_frenos_stop', 'Luces de Freno (Stop)'),
            ('luc_direccionales', 'Luces Direccionales'), ('luc_parqueo_estacionarias', 'Luces de Parqueo/Estacionarias'),
            ('luc_reversa_alarma', 'Luz y Alarma de Reversa'), ('luc_delimitadoras_cocuyos', 'Luces Delimitadoras (Cocuyos)')
        ]),
        ("SUSPENSIÓN Y REPUESTO", False, [
            ('lla_tuercas_pernos', 'Tuercas y Pernos Completos'), ('lla_repuesto_operativa', 'Llanta Repuesto Operativa'),
            ('lla_suspension_muelles', 'Suspensión y Muelles')
        ]),
        ("SISTEMA DE FRENOS", False, [
            ('fre_pedal_firme', 'Firmeza Pedal de Freno'),
            ('fre_parqueo_mano', 'Freno de Parqueo/Mano'),
            ('fre_presion_aire_manometro', 'Manómetro Presión Aire'),
            ('mec_freno_motor', 'Freno de Motor'),
            ('mec_freno_ahogo', 'Freno de Ahogo')
        ]),
        ("MANDOS DE CABINA", False, [
            ('fre_juego_direccion', 'Juego de Dirección'),
            ('fre_pito_corneta', 'Pito y Corneta'),
            ('fre_limpiaparabrisas_plumillas', 'Limpiaparabrisas y Plumillas')
        ]),
        ("CARROCERÍA Y ESTRUCTURA", False, [
            ('car_estado_estructura', 'Estado de Estructura General'), ('car_compuertas_carpas_amarres', 'Compuertas, Carpas y Amarres'),
            ('car_cinturones_seguridad', 'Cinturones de Seguridad'), ('car_espejos_retrovisores', 'Espejos Retrovisores'),
            ('car_vidrio_parabrisas', 'Vidrio Parabrisas')
        ]),
        ("EQUIPO DE PREVENCIÓN", False, [
            ('equ_extintor_10lbs', 'Extintor Cargado'), ('equ_tacos_bloqueo', 'Tacos de Bloqueo'),
            ('equ_senales_reflectivas', 'Señales Reflectivas'), ('equ_gato_hidraulico', 'Gato Hidráulico'),
            ('equ_cruceta_herramientas', 'Cruceta y Herramientas'), ('equ_botiquin_completo', 'Botiquín Completo')
        ])
    ]

    try:
        novedades_dict = json.loads(insp.get('detalles_novedades_json') or '{}')
    except Exception:
        novedades_dict = {}

    story.append(Spacer(1, 10))

    for titulo, es_doc, campos in checklist_config:
        story.append(Paragraph(f"<b>{titulo}</b>", sub_title_style))
        tabla_datos = [["Ítem Inspeccionado", "Estado", "Observación / Novedad"]]

        for campo_db, label in campos:
            valor = insp.get(campo_db)
            estado_lbl = get_estado_html(valor, es_doc)
            obs = ''
            if valor in [2, 3]:
                claves_busqueda = alias_novedades.get(campo_db, [campo_db])
                detalles_encontrados = [
                    novedades_dict[k].get('detalle', '').strip()
                    for k in claves_busqueda
                    if k in novedades_dict and isinstance(novedades_dict[k], dict) and novedades_dict[k].get('detalle')
                ]
                obs = " | ".join(detalles_encontrados) if detalles_encontrados else 'Sin novedad'

            tabla_datos.append([Paragraph(label, cell_style), Paragraph(estado_lbl, cell_style), Paragraph(obs, cell_style)])

        t_grupo = Table(tabla_datos, colWidths=[200, 80, 260])
        t_grupo.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#015249')), ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
            ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'), ('GRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
            ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'), ('BOTTOMPADDING', (0, 0), (-1, -1), 2), ('TOPPADDING', (0, 0), (-1, -1), 2)
        ]))
        story.append(t_grupo)
        story.append(Spacer(1, 5))

    story.append(Paragraph("<b>ESQUEMA POSICIONAL DE LLANTAS</b>", sub_title_style))
    try:
        llantas_dict = json.loads(insp.get('estado_llantas_json') or '{}')
    except Exception:
        llantas_dict = {}

    if llantas_dict:
        llantas_data = [["Posición de la Llanta", "Estado Labrado", "Novedad Reportada"]]
        for pos, l_data in llantas_dict.items():
            if not isinstance(l_data, dict):
                continue
            lab_txt = str(l_data.get('labrado')).upper()
            color_l = "#16a34a" if lab_txt == 'OPERATIVA' else ("#dc2626" if lab_txt == 'LISA' else "#d97706")
            llantas_data.append([
                Paragraph(l_data.get('nombre_legible', pos), cell_style),
                Paragraph(f"<font color='{color_l}'><b>{lab_txt}</b></font>", cell_style),
                Paragraph(l_data.get('novedad', ''), cell_style)
            ])
        t_llan = Table(llantas_data, colWidths=[200, 80, 260])
        t_llan.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#015249')), ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
            ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'), ('GRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
            ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'), ('BOTTOMPADDING', (0, 0), (-1, -1), 2)
        ]))
        story.append(t_llan)
    else:
        story.append(Paragraph("No se registró esquema posicional de llantas en esta inspección.", cell_style))

    def convertir_base64_rlimage(b64_string, w, h):
        try:
            if b64_string and ',' in b64_string:
                img_data = base64.b64decode(b64_string.split(',')[1])
                img_buffer = io.BytesIO(img_data)
                return RLImage(img_buffer, width=w, height=h, kind='proportional')
        except Exception:
            pass
        return Paragraph("<i>No disponible</i>", cell_style)

    if insp.get('observaciones_hallazgos'):
        story.append(Spacer(1, 10))
        story.append(Paragraph("<b>OBSERVACIONES GENERALES DEL CONDUCTOR</b>", sub_title_style))
        story.append(Paragraph(f"<i>{insp['observaciones_hallazgos']}</i>", cell_style))

    story.append(Spacer(1, 15))
    story.append(Paragraph("<b>AUTENTICACIÓN Y FIRMA</b>", sub_title_style))

    declaracion_texto = "<b>Declaración de Veracidad y Cumplimiento Normativo:</b> Declaro bajo la gravedad de juramento que la información aquí registrada es veraz, exacta y ha sido recolectada mediante inspección física directa del vehículo. Este registro preoperacional da cumplimiento estricto al <b>Paso 16 de la Metodología del Plan Estratégico de Seguridad Vial (PESV)</b>, adoptada mediante la <b>Resolución 40595 de 2022 del Ministerio de Transporte de Colombia.</b>"
    story.append(Paragraph(declaracion_texto, cell_style))
    story.append(Spacer(1, 10))

    img_firma = convertir_base64_rlimage(insp.get('firma_grafica_base64'), 2 * inch, 1 * inch)
    img_foto = convertir_base64_rlimage(insp.get('foto_conductor_base64'), 1.2 * inch, 1.2 * inch)

    firma_data = [
        [Paragraph("<b>Foto Auditoría:</b>", cell_style), Paragraph("<b>Firma Gráfica:</b>", cell_style)],
        [img_foto, img_firma]
    ]
    t_firma = Table(firma_data, colWidths=[150, 200])
    t_firma.setStyle(TableStyle([
        ('BOX', (0, 0), (-1, -1), 1, colors.HexColor('#16a34a')),
        ('GRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
        ('BACKGROUND', (0, 0), (-1, -1), colors.HexColor('#f0fdf4')),
        ('ALIGN', (0, 0), (-1, -1), 'CENTER'),
        ('VALIGN', (0, 0), (-1, -1), 'MIDDLE')
    ]))
    story.append(t_firma)

    doc.build(story)
    buffer.seek(0)

    return send_file(
        buffer,
        as_attachment=True,
        download_name=f"Preoperacional_{consecutivo}.pdf",
        mimetype='application/pdf'
    )


# ==============================================================================
# 3. MANTENIMIENTO BD POR INQUILINO (CRON CON LEY 1, LEY 5 Y AUDITORÍA LEY 8)
# ==============================================================================
@bp_preoperacional.route('/cron/mantenimiento_bd', methods=['GET'])
@cron_token_required
def cron_limpieza_datos():
    """
    CRON JOB: Depura registros preoperacionales con antigüedad superior a 12 meses
    iterando explícitamente por inquilino (WHERE id_empresa = %s, Ley 1), aplicando
    bloqueo pesimista FOR UPDATE con Retry/Backoff (Ley 5) y registrando cada
    depuración en registro_operaciones_bqa_one (Ley 8).
    """
    empresa_filtro = str(request.args.get('empresa_id') or '').strip()

    cur_emp = None
    try:
        mysql.connection.commit()
        cur_emp = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        if empresa_filtro:
            cur_emp.execute(
                "SELECT nit, nombre_comercial FROM empresas WHERE nit = %s",
                (empresa_filtro,)
            )
        else:
            cur_emp.execute(
                "SELECT nit, nombre_comercial FROM empresas WHERE nit IS NOT NULL AND nit != ''"
            )
        empresas = cur_emp.fetchall()
    except Exception as e:
        return jsonify({"success": False, "message": f"Error consultando empresas para mantenimiento: {str(e)}"}), 500
    finally:
        if cur_emp:
            cur_emp.close()

    filas_eliminadas_total = 0

    for emp in empresas:
        nit_emp = str(emp.get('nit') or '').strip()
        nom_emp = str(emp.get('nombre_comercial') or 'Sistema').strip()
        if not nit_emp:
            continue

        for intento in range(3):
            cur_tx = None
            try:
                cur_tx = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
                cur_tx.execute("""
                    SELECT id_inspeccion
                    FROM inspeccion_preoperacional
                    WHERE id_empresa = %s
                      AND fecha_inspeccion < DATE_SUB(CURDATE(), INTERVAL 12 MONTH)
                    FOR UPDATE
                """, (nit_emp,))
                rows_exp = cur_tx.fetchall()

                if not rows_exp:
                    mysql.connection.commit()
                    break

                cur_tx.execute("""
                    DELETE FROM inspeccion_preoperacional
                    WHERE id_empresa = %s
                      AND fecha_inspeccion < DATE_SUB(CURDATE(), INTERVAL 12 MONTH)
                """, (nit_emp,))
                eliminadas_emp = int(cur_tx.rowcount or 0)

                if eliminadas_emp > 0:
                    _registrar_auditoria_preop(
                        cur_tx,
                        'CRON_PURGA_PREOPERACIONALES_12M',
                        {
                            'id_empresa': nit_emp,
                            'registros_eliminados': eliminadas_emp
                        },
                        empresa_id=nit_emp,
                        empresa_nombre=nom_emp,
                        usuario_nombre=session.get('nombre') or 'CRON_SISTEMA',
                        cedula_usr=session.get('cedula') or 'CRON'
                    )
                    filas_eliminadas_total += eliminadas_emp

                mysql.connection.commit()
                break
            except Exception as e_tx:
                mysql.connection.rollback()
                if _es_error_concurrencia(e_tx) and intento < 2:
                    time.sleep(0.35 * (intento + 1))
                    continue
                return jsonify({"success": False, "message": f"Error en mantenimiento para empresa {nit_emp}: {str(e_tx)}"}), 500
            finally:
                if cur_tx:
                    cur_tx.close()

    return jsonify({
        "success": True,
        "message": "Mantenimiento BD Flota completado exitosamente.",
        "registros_eliminados": filas_eliminadas_total
    }), 200


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_preoperacional.after_request
def aplicar_cabeceras_anticache_preoperacional(response):
    """
    Garantiza cabeceras HTTP anti-caché en vistas HTML y respuestas JSON de
    inspecciones preoperacionales sin interferir con descargas binarias PDF.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response