# MÓDULO: FLOTA-CARGA | SUBMÓDULO: GESTION_OPERATIVA | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_flotacarga_operativa.py
import os
import io
import json
import math
import time
from datetime import datetime
from functools import wraps

import qrcode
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
    send_file,
    current_app
)
from reportlab.pdfgen import canvas
from reportlab.lib.units import inch
from reportlab.lib.utils import ImageReader

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador,
    parsear_json_lista
)

bp_flotacarga_operativa = Blueprint(
    'flotacarga_operativa',
    __name__,
    url_prefix='/gestor_flota/operativa_bp'
)


def _es_error_concurrencia(err):
    if isinstance(err, MySQLdb.OperationalError) and err.args and err.args[0] in (1213, 1205):
        return True
    txt = str(err).lower()
    return ('1213' in txt) or ('1205' in txt) or ('deadlock' in txt) or ('lock wait timeout' in txt)


def _es_solicitud_api_operativa():
    return (
        request.path.startswith('/gestor_flota/operativa_bp/api/')
        or request.path.startswith('/api/')
        or request.args.get('formato') == 'json'
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA FLOTA-CARGA (PAQUETE + ROL GRANULAR)
# ==============================================================================
def gestor_flota_required(f):
    """
    Valida en dos capas desacopladas de tipo_empresa:
    1. Capa Inquilino (Plug & Play): Que la empresa tenga activo el paquete SaaS
       'FLOTA-CARGA' (respetando el bypass corporativo de 901811727).
    2. Capa Rol Operativo y Permiso Granular:
       - Perfiles directos autorizados: controlador_flotacarga, gestor_flotacarga,
         controlador_transportecarga, controlador_pesv y admin_general.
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
            if _es_solicitud_api_operativa():
                return jsonify({
                    "success": False,
                    "status": "error",
                    "error": msg_pkg,
                    "message": msg_pkg
                }), 403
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
            'controlador_transportecarga',
            'controlador_pesv'
        }
        perfiles_directos_autorizados = {
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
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
            msg_rol = 'Acceso denegado: Se requiere permiso de Controlador de Flota de Carga para ingresar a Gestión Operativa.'
            if _es_solicitud_api_operativa():
                return jsonify({
                    "success": False,
                    "status": "error",
                    "error": msg_rol,
                    "message": msg_rol
                }), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# HERRAMIENTAS AUXILIARES, CONFIGURACIÓN Y AUDITORÍA TRANSACCIONAL (LEY 8)
# ==============================================================================
def _obtener_tamano_media_carta():
    return current_app.config.setdefault('BQA_HALF_LETTER_SIZE', (5.5 * inch, 8.5 * inch))


def calcular_distancia(lat1, lon1, lat2, lon2):
    radio_tierra = 6371000
    phi1 = math.radians(float(lat1))
    phi2 = math.radians(float(lat2))
    delta_phi = math.radians(float(lat2) - float(lat1))
    delta_lambda = math.radians(float(lon2) - float(lon1))
    a = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return radio_tierra * c


def _obtener_datos_usuario_auditoria(cur):
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '0').strip()
    empresa_nombre = str(session.get('empresa') or '').strip()
    usuario_nombre = str(session.get('nombre') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()
    usuario_id = session.get('usuario_id')

    if (not usuario_nombre or not cedula_usr or cedula_usr == 'N/A') and usuario_id and empresa_id and empresa_id != '0':
        cur.execute(
            "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (usuario_id, empresa_id)
        )
        row_u = cur.fetchone()
        if row_u:
            nombre_db = row_u.get('nombre') if isinstance(row_u, dict) else row_u[0]
            cedula_db = row_u.get('cedula') if isinstance(row_u, dict) else row_u[1]
            if nombre_db and not usuario_nombre:
                usuario_nombre = str(nombre_db).strip()
            if cedula_db and (not cedula_usr or cedula_usr == 'N/A'):
                cedula_usr = str(cedula_db).strip()

    if not empresa_nombre and empresa_id and empresa_id != '0':
        cur.execute(
            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (empresa_id,)
        )
        row_e = cur.fetchone()
        if row_e:
            emp_db = row_e.get('nombre_comercial') if isinstance(row_e, dict) else row_e[0]
            if emp_db:
                empresa_nombre = str(emp_db).strip()

    return {
        'empresa': empresa_nombre or 'Sistema',
        'empresa_id': empresa_id or '0',
        'usuario': usuario_nombre or 'Sistema',
        'cedula': cedula_usr or str(usuario_id or 'N/A').strip()
    }


def _registrar_auditoria_operativa(cur, accion, datos_detalle):
    """
    Registra atómicamente cada mutación o generación ejecutiva en la tabla
    oficial registro_operaciones_bqa_one respetando estrictamente la Ley 8.
    """
    ctx = _obtener_datos_usuario_auditoria(cur)
    payload = {'accion': accion}
    if isinstance(datos_detalle, dict):
        for k, v in datos_detalle.items():
            k_low = str(k).lower()
            if 'password' in k_low or 'clave' in k_low:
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
        ctx['empresa'],
        ctx['empresa_id'],
        'B_bp_flotacarga_operativa.py',
        'flotacarga_operativa',
        json.dumps(payload, ensure_ascii=False, default=str),
        ctx['usuario'],
        ctx['cedula']
    ))


def _obtener_funcionalidades_empresa(cur, empresa_id):
    llave = str(empresa_id or session.get('nit') or '').strip()
    default_flags = ['registro_paradas', 'captura_odometro_manual']
    if not llave:
        return session.get('funcionalidades_operador', default_flags)

    cur.execute(
        "SELECT submodulos_activos, funcionalidades_operador FROM empresas WHERE nit = %s LIMIT 1",
        (llave,)
    )
    row = cur.fetchone()
    if not row:
        return default_flags

    if row.get('submodulos_activos') is not None:
        session['submodulos_activos'] = parsear_json_lista(row.get('submodulos_activos'))

    raw_func = row.get('funcionalidades_operador')
    if raw_func is None or str(raw_func).strip() == '':
        return default_flags

    try:
        parsed = json.loads(raw_func) if isinstance(raw_func, str) else raw_func
        if isinstance(parsed, list):
            session['funcionalidades_operador'] = parsed
            return parsed
    except Exception:
        pass
    return default_flags


def _cargar_contexto_base_operativa(empresa_id):
    """
    Carga de forma unificada y aislada por empresa (Ley 1 + Ley 5) los datos
    requeridos por todos los modales de trabajo del tablero operativo.
    """
    llave_empresa = str(empresa_id or session.get('nit') or '').strip()
    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT * FROM rutas WHERE id_empresa = %s ORDER BY id DESC",
            (llave_empresa,)
        )
        rutas_db = cur.fetchall()

        cur.execute("""
            SELECT id, placa, tipo, caja_de_carga, `capacidad (kg)`, referencia, propiedad
            FROM vehiculos
            WHERE id_empresa = %s
            ORDER BY placa ASC
        """, (llave_empresa,))
        vehiculos_db = cur.fetchall()

        vehiculos_propios = [
            v for v in vehiculos_db
            if str(v.get('propiedad') or '').strip().lower() == 'propio'
        ]

        tipos_vehiculos = []
        for v in vehiculos_propios:
            if v.get('tipo') and v['tipo'] not in tipos_vehiculos:
                tipos_vehiculos.append(v['tipo'])

        funcionalidades_operador = _obtener_funcionalidades_empresa(cur, llave_empresa)
    finally:
        cur.close()

    hoy_str = datetime.now().strftime('%Y-%m-%d')
    nombre_usr = session.get('nombre', 'Controlador')

    return {
        'nit': session.get('nit') or llave_empresa,
        'empresa': session.get('empresa'),
        'nombre': nombre_usr,
        'usuario': nombre_usr,
        'rutas': rutas_db,
        'vehiculos': vehiculos_db,
        'vehiculos_propios': vehiculos_propios,
        'tipos_vehiculos': tipos_vehiculos,
        'funcionalidades_operador': funcionalidades_operador,
        'tiene_paquete_mantenimiento': empresa_tiene_paquete_activo('MANTENIMIENTO'),
        'url_volver_controlador': '/gestor_flota/dashboard',
        'url_volver_hub': '/hub_administracion/dashboard',
        'puntos_ruta': [],
        'filtros': {'fecha': hoy_str, 'placa': ''},
        'hoy_str': hoy_str
    }


# ==============================================================================
# 1. TABLERO DE TRABAJO BASE Y GESTIÓN DE RUTAS (EN MODAL)
# ==============================================================================
@bp_flotacarga_operativa.route('/')
@login_required_custom
@gestor_flota_required
def index():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    ctx = _cargar_contexto_base_operativa(empresa_id)
    modal_solicitado = request.args.get('modal', '').strip().lower()

    return render_template(
        'B_flotacarga_operativa.html',
        active_module='dashboard',
        modal_inicial=modal_solicitado,
        **ctx
    )


@bp_flotacarga_operativa.route('/rutas', methods=['GET', 'POST'])
@login_required_custom
@gestor_flota_required
def gestion_rutas():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    empresa_nombre = session.get('empresa')

    if request.method == 'POST':
        accion = request.form.get('accion', '').strip().lower()

        if accion == 'crear':
            nombre_ruta = request.form.get('nombre_ruta', '').strip()
            tipo_ruta = request.form.get('tipo_ruta', '').strip()

            if nombre_ruta and tipo_ruta:
                for intento in range(3):
                    cur = None
                    try:
                        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
                        cur.execute("""
                            SELECT id FROM rutas
                            WHERE id_empresa = %s AND nombre_ruta = %s
                            LIMIT 1 FOR UPDATE
                        """, (empresa_id, nombre_ruta))
                        existente = cur.fetchone()
                        if existente:
                            mysql.connection.rollback()
                            flash(f"La ruta '{nombre_ruta}' ya se encuentra registrada en su empresa.", "danger")
                            break

                        cur.execute("""
                            INSERT INTO rutas (empresa, id_empresa, nombre_ruta, tipo_ruta)
                            VALUES (%s, %s, %s, %s)
                        """, (empresa_nombre, empresa_id, nombre_ruta, tipo_ruta))
                        nuevo_id = cur.lastrowid

                        _registrar_auditoria_operativa(cur, 'CREAR_RUTA', {
                            'id_ruta': nuevo_id,
                            'nombre_ruta': nombre_ruta,
                            'tipo_ruta': tipo_ruta
                        })
                        mysql.connection.commit()
                        flash(f"Ruta '{nombre_ruta}' registrada correctamente.", "success")
                        break
                    except Exception as e:
                        mysql.connection.rollback()
                        if _es_error_concurrencia(e) and intento < 2:
                            time.sleep(0.4 * (intento + 1))
                            continue
                        flash(f"Error al registrar la ruta: {str(e)}", "danger")
                        break
                    finally:
                        if cur:
                            cur.close()
            else:
                flash("El nombre y el tipo de ruta son obligatorios.", "warning")

        elif accion == 'editar':
            ruta_id = request.form.get('ruta_id', '').strip()
            nombre_ruta = request.form.get('nombre_ruta', '').strip()
            tipo_ruta = request.form.get('tipo_ruta', '').strip()

            if ruta_id and nombre_ruta and tipo_ruta:
                for intento in range(3):
                    cur = None
                    try:
                        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
                        cur.execute("""
                            SELECT id, nombre_ruta, tipo_ruta
                            FROM rutas
                            WHERE id = %s AND id_empresa = %s
                            FOR UPDATE
                        """, (ruta_id, empresa_id))
                        ruta_previa = cur.fetchone()
                        if not ruta_previa:
                            mysql.connection.rollback()
                            flash("Ruta no encontrada o no pertenece a su empresa.", "danger")
                            break

                        cur.execute("""
                            SELECT id FROM rutas
                            WHERE id_empresa = %s AND nombre_ruta = %s AND id != %s
                            LIMIT 1
                        """, (empresa_id, nombre_ruta, ruta_id))
                        if cur.fetchone():
                            mysql.connection.rollback()
                            flash(f"Ya existe otra ruta registrada con el nombre '{nombre_ruta}'.", "warning")
                            break

                        cur.execute("""
                            UPDATE rutas
                            SET nombre_ruta = %s, tipo_ruta = %s
                            WHERE id = %s AND id_empresa = %s
                        """, (nombre_ruta, tipo_ruta, ruta_id, empresa_id))

                        _registrar_auditoria_operativa(cur, 'EDITAR_RUTA', {
                            'id_ruta': ruta_id,
                            'anterior': {
                                'nombre_ruta': ruta_previa.get('nombre_ruta'),
                                'tipo_ruta': ruta_previa.get('tipo_ruta')
                            },
                            'nuevo': {
                                'nombre_ruta': nombre_ruta,
                                'tipo_ruta': tipo_ruta
                            }
                        })
                        mysql.connection.commit()
                        flash(f"Ruta '{nombre_ruta}' actualizada correctamente.", "success")
                        break
                    except Exception as e:
                        mysql.connection.rollback()
                        if _es_error_concurrencia(e) and intento < 2:
                            time.sleep(0.4 * (intento + 1))
                            continue
                        flash("Error al actualizar la ruta.", "danger")
                        break
                    finally:
                        if cur:
                            cur.close()

        elif accion == 'eliminar':
            ruta_id = request.form.get('ruta_id', '').strip()
            if ruta_id:
                for intento in range(3):
                    cur = None
                    try:
                        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
                        cur.execute("""
                            SELECT id, nombre_ruta, tipo_ruta
                            FROM rutas
                            WHERE id = %s AND id_empresa = %s
                            FOR UPDATE
                        """, (ruta_id, empresa_id))
                        ruta_borrar = cur.fetchone()
                        if not ruta_borrar:
                            mysql.connection.rollback()
                            flash("Ruta no encontrada o no pertenece a su empresa.", "danger")
                            break

                        cur.execute(
                            "DELETE FROM rutas WHERE id = %s AND id_empresa = %s",
                            (ruta_id, empresa_id)
                        )
                        _registrar_auditoria_operativa(cur, 'ELIMINAR_RUTA', {
                            'id_ruta': ruta_id,
                            'nombre_ruta': ruta_borrar.get('nombre_ruta'),
                            'tipo_ruta': ruta_borrar.get('tipo_ruta')
                        })
                        mysql.connection.commit()
                        flash("Ruta eliminada correctamente.", "success")
                        break
                    except Exception as e:
                        mysql.connection.rollback()
                        if _es_error_concurrencia(e) and intento < 2:
                            time.sleep(0.4 * (intento + 1))
                            continue
                        flash("Error al eliminar la ruta.", "danger")
                        break
                    finally:
                        if cur:
                            cur.close()

        return redirect(url_for('flotacarga_operativa.gestion_rutas', modal='rutas'))

    ctx = _cargar_contexto_base_operativa(empresa_id)
    modal_solicitado = request.args.get('modal', '').strip().lower()

    return render_template(
        'B_flotacarga_operativa.html',
        active_module='dashboard',
        modal_inicial=modal_solicitado,
        **ctx
    )


# ==============================================================================
# 2. MAPA Y ANALÍTICA DE RUTAS (EN MODAL + SOPORTE AJAX EN TIEMPO REAL)
# ==============================================================================
@bp_flotacarga_operativa.route('/mapa_rutas', methods=['GET'])
@login_required_custom
@gestor_flota_required
def mapa_rutas():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    fecha_filtro = request.args.get('fecha', datetime.now().strftime('%Y-%m-%d')).strip()
    placa_filtro = request.args.get('placa', '').upper().strip()

    puntos_ruta = []
    if placa_filtro:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            cur.execute("""
                SELECT
                    latitud,
                    longitud,
                    fecha_hora_inicio as fecha_hora,
                    tipo_evento,
                    subtipo_evento,
                    descripcion
                FROM bitacora_viajes_flotacarga
                WHERE id_empresa = %s AND placa = %s AND DATE(fecha_hora_inicio) = %s
                AND latitud IS NOT NULL AND longitud IS NOT NULL
                ORDER BY fecha_hora_inicio ASC
            """, (empresa_id, placa_filtro, fecha_filtro))

            for row in cur.fetchall():
                puntos_ruta.append({
                    'latitud': float(row['latitud']),
                    'longitud': float(row['longitud']),
                    'fecha_hora': (
                        row['fecha_hora'].strftime('%Y-%m-%d %H:%M:%S')
                        if isinstance(row['fecha_hora'], datetime)
                        else str(row['fecha_hora'])
                    ),
                    'tipo_evento': row.get('tipo_evento') or '',
                    'subtipo_evento': row.get('subtipo_evento') or '',
                    'descripcion': row.get('descripcion') or ''
                })
        finally:
            cur.close()

    if request.headers.get('X-Requested-With') == 'XMLHttpRequest' or request.args.get('formato') == 'json':
        return jsonify({
            'status': 'success',
            'puntos_ruta': puntos_ruta,
            'filtros': {'fecha': fecha_filtro, 'placa': placa_filtro}
        }), 200

    ctx = _cargar_contexto_base_operativa(empresa_id)
    ctx['puntos_ruta'] = puntos_ruta
    ctx['filtros'] = {'fecha': fecha_filtro, 'placa': placa_filtro}

    return render_template(
        'B_flotacarga_operativa.html',
        active_module='mapa_rutas',
        modal_inicial='mapa_rutas',
        **ctx
    )


# ==============================================================================
# 3. GENERACIÓN E IMPRESIÓN DE CÓDIGOS QR (EN MODAL + PDF)
# ==============================================================================
@bp_flotacarga_operativa.route('/qrs')
@login_required_custom
@gestor_flota_required
def generacion_qrs():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    ctx = _cargar_contexto_base_operativa(empresa_id)

    return render_template(
        'B_flotacarga_operativa.html',
        active_module='qrs',
        modal_inicial='qrs',
        **ctx
    )


def _generar_pdf_qrs(vehiculos_list, nit_empresa, nombre_empresa):
    half_letter = _obtener_tamano_media_carta()
    buffer = io.BytesIO()
    c = canvas.Canvas(buffer, pagesize=half_letter)
    width, height = half_letter

    base_dir = os.path.abspath(os.path.dirname(__file__))
    static_dir = os.path.join(base_dir, '..', 'static')
    logo_cliente_png_upper = os.path.join(static_dir, f'logo_{nit_empresa}.PNG')
    logo_cliente_png_lower = os.path.join(static_dir, f'logo_{nit_empresa}.png')
    logo_cliente_path = logo_cliente_png_upper if os.path.exists(logo_cliente_png_upper) else logo_cliente_png_lower
    logo_app_path = os.path.join(static_dir, 'logo_energix360.png')

    for v in vehiculos_list:
        placa = str(v['placa']).strip().upper()
        qr_data = {"placa": placa, "nit": str(nit_empresa), "empresa": nombre_empresa}
        if v.get('tipo'):
            qr_data['tipo'] = str(v['tipo']).strip()
        qr_json = json.dumps(qr_data, ensure_ascii=False)

        qr = qrcode.QRCode(version=1, box_size=10, border=2)
        qr.add_data(qr_json)
        qr.make(fit=True)
        img_qr = qr.make_image(fill_color="#015249", back_color="white")

        qr_buffer = io.BytesIO()
        img_qr.save(qr_buffer, format="PNG")
        qr_buffer.seek(0)
        qr_image_reader = ImageReader(qr_buffer)

        if os.path.exists(logo_cliente_path):
            try:
                c.drawImage(
                    logo_cliente_path,
                    width / 2 - 1.5 * inch,
                    height - 1.5 * inch,
                    width=3 * inch,
                    height=1 * inch,
                    preserveAspectRatio=True,
                    anchor='c'
                )
            except Exception:
                pass

        c.setFillColorRGB(0.0039, 0.321, 0.286)
        c.setFont("Helvetica-Bold", 32)
        c.drawCentredString(width / 2, height - 2.2 * inch, placa)

        c.setFillColorRGB(0.2, 0.2, 0.2)
        c.setFont("Helvetica", 14)
        c.drawCentredString(width / 2, height - 2.5 * inch, f"Propiedad de: {nombre_empresa}")

        qr_size = 3.8 * inch
        c.drawImage(
            qr_image_reader,
            width / 2 - qr_size / 2,
            height / 2 - qr_size / 2 - 0.3 * inch,
            width=qr_size,
            height=qr_size
        )

        if os.path.exists(logo_app_path):
            try:
                c.drawImage(
                    logo_app_path,
                    width / 2 - 1 * inch,
                    0.5 * inch,
                    width=2 * inch,
                    height=0.5 * inch,
                    preserveAspectRatio=True,
                    anchor='c'
                )
            except Exception:
                pass

        c.showPage()

    c.save()
    buffer.seek(0)
    return buffer


@bp_flotacarga_operativa.route('/qrs/imprimir/<int:vehiculo_id>')
@login_required_custom
@gestor_flota_required
def imprimir_qr_individual(vehiculo_id):
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_qr = str(session.get('nit') or empresa_id).strip()
    empresa_nombre = session.get('empresa') or 'Empresa'

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("SELECT placa, tipo FROM vehiculos WHERE id = %s AND id_empresa = %s", (vehiculo_id, empresa_id))
        vehiculo = cur.fetchone()
    finally:
        cur.close()

    if not vehiculo:
        flash("Vehículo no encontrado.", "danger")
        return redirect(url_for('flotacarga_operativa.generacion_qrs'))

    pdf_buffer = _generar_pdf_qrs([vehiculo], nit_qr, empresa_nombre)
    return send_file(pdf_buffer, as_attachment=False, download_name=f"QR_{vehiculo['placa']}.pdf", mimetype='application/pdf')


@bp_flotacarga_operativa.route('/qrs/imprimir_todos')
@login_required_custom
@gestor_flota_required
def imprimir_todos_qrs():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_qr = str(session.get('nit') or empresa_id).strip()
    empresa_nombre = session.get('empresa') or 'Empresa'

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("SELECT placa, tipo FROM vehiculos WHERE id_empresa = %s ORDER BY placa ASC", (empresa_id,))
        vehiculos_list = cur.fetchall()
    finally:
        cur.close()

    if not vehiculos_list:
        flash("No hay vehículos registrados en su empresa para imprimir códigos QR.", "warning")
        return redirect(url_for('flotacarga_operativa.generacion_qrs'))

    pdf_buffer = _generar_pdf_qrs(vehiculos_list, nit_qr, empresa_nombre)
    return send_file(pdf_buffer, as_attachment=False, download_name=f"Todos_QRs_{empresa_nombre}.pdf", mimetype='application/pdf')


@bp_flotacarga_operativa.route('/qrs/imprimir_terceros')
@login_required_custom
@gestor_flota_required
def imprimir_qr_terceros():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_qr = str(session.get('nit') or empresa_id).strip()
    empresa_nombre = session.get('empresa') or 'Empresa'
    half_letter = _obtener_tamano_media_carta()

    buffer = io.BytesIO()
    c = canvas.Canvas(buffer, pagesize=half_letter)
    width, height = half_letter

    url_terceros = request.host_url.rstrip('/') + url_for('validacion_terceros_carga.ingreso_terceros', nit_empresa=nit_qr)

    qr = qrcode.QRCode(version=1, box_size=10, border=2)
    qr.add_data(url_terceros)
    qr.make(fit=True)

    img_qr = qr.make_image(fill_color="#0f172a", back_color="white")
    qr_buffer = io.BytesIO()
    img_qr.save(qr_buffer, format="PNG")
    qr_buffer.seek(0)
    qr_image_reader = ImageReader(qr_buffer)

    c.setFillColorRGB(0.0039, 0.321, 0.286)
    c.setFont("Helvetica-Bold", 16)
    c.drawCentredString(width / 2, height - 1.5 * inch, "ACCESO VEHÍCULOS TERCEROS")

    c.setFillColorRGB(0.2, 0.2, 0.2)
    c.setFont("Helvetica", 11)
    c.drawCentredString(width / 2, height - 1.8 * inch, "Escanee para validar su placa, pagar derechos y registrar")
    c.drawCentredString(width / 2, height - 2.0 * inch, "el preoperacional obligatorio.")

    qr_size = 4 * inch
    c.drawImage(qr_image_reader, width / 2 - qr_size / 2, height / 2 - qr_size / 2 - 0.5 * inch, width=qr_size, height=qr_size)

    c.showPage()
    c.save()
    buffer.seek(0)

    return send_file(buffer, as_attachment=False, download_name=f"QR_Porteria_Terceros_{empresa_nombre}.pdf", mimetype='application/pdf')


# ==============================================================================
# 4. INFORMES EJECUTIVOS DE DESEMPEÑO DE FLOTA (EXCEL Y EN PANTALLA / MODAL)
# ==============================================================================
@bp_flotacarga_operativa.route('/rutas/informe_acpm', methods=['POST'])
@login_required_custom
@gestor_flota_required
def informe_acpm():
    import pandas as pd

    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    fecha_inicio = request.form.get('fecha_inicio')
    fecha_fin = request.form.get('fecha_fin')

    if not fecha_inicio or not fecha_fin:
        flash("Las fechas de inicio y fin son obligatorias para generar el informe.", "danger")
        return redirect(url_for('flotacarga_operativa.index'))

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("""
            SELECT placa, tipo, referencia, caja_de_carga, `capacidad (kg)`, limite_minimo_rend_combustible, limite_maximo_rend_combustible
            FROM vehiculos
            WHERE id_empresa = %s AND propiedad = 'Propio'
            ORDER BY placa ASC
        """, (empresa_id,))
        vehiculos = cur.fetchall()

        datos_informe = []

        for vh in vehiculos:
            placa = vh['placa']
            capacidad_kg = float(vh['capacidad (kg)'] or 0)
            limite_min = float(vh['limite_minimo_rend_combustible'] or 0)
            limite_max = float(vh['limite_maximo_rend_combustible'] or 0)

            estandar_str = f"{limite_min}-{limite_max}" if limite_min and limite_max else "N/A"

            cur.execute("""
                SELECT COUNT(id) as num_viajes, SUM(peso_evento) as total_carga_kg
                FROM bitacora_viajes_flotacarga
                WHERE id_empresa = %s AND placa = %s AND tipo_evento = 'INICIO_RUTA'
                  AND DATE(fecha_hora_inicio) BETWEEN %s AND %s
            """, (empresa_id, placa, fecha_inicio, fecha_fin))
            viajes_data = cur.fetchone()

            num_viajes = int(viajes_data['num_viajes'] or 0)
            total_carga_kg = float(viajes_data['total_carga_kg'] or 0)

            capacidad_total_teorica = num_viajes * capacidad_kg
            eficiencia_carga = (total_carga_kg / capacidad_total_teorica * 100) if capacidad_total_teorica > 0 else 0

            cur.execute("""
                SELECT SUM(galones_tanqueados) as total_galones,
                       SUM(kilometraje_recorrido) as total_km
                FROM autorizaciones_tanqueo_flota
                WHERE id_empresa = %s AND placa = %s AND estatus_tanqueo = 'Completado'
                  AND DATE(fecha_hora) BETWEEN %s AND %s
            """, (empresa_id, placa, fecha_inicio, fecha_fin))
            tanqueos_data = cur.fetchone()

            total_costo = 0
            try:
                cur.execute("""
                    SELECT SUM(valor_tanqueo) as total_costo
                    FROM autorizaciones_tanqueo_flota
                    WHERE id_empresa = %s AND placa = %s AND estatus_tanqueo = 'Completado'
                      AND DATE(fecha_hora) BETWEEN %s AND %s
                """, (empresa_id, placa, fecha_inicio, fecha_fin))
                costo_data = cur.fetchone()
                total_costo = float(costo_data['total_costo'] or 0) if costo_data else 0
            except Exception:
                pass

            total_galones = float(tanqueos_data['total_galones'] or 0) if tanqueos_data else 0
            total_km = float(tanqueos_data['total_km'] or 0) if tanqueos_data else 0

            rendimiento_actual = round(total_km / total_galones, 2) if total_galones > 0 else 0
            gal_km = round(total_galones / total_km, 4) if total_km > 0 else 0
            costo_kg = round(total_costo / total_carga_kg, 2) if total_carga_kg > 0 else 0

            calificacion = "N/A"
            if limite_min > 0 and limite_max > 0 and rendimiento_actual > 0:
                if rendimiento_actual < limite_min:
                    calificacion = "MAL"
                elif limite_min <= rendimiento_actual <= limite_max:
                    calificacion = "REGULAR"
                else:
                    calificacion = "BIEN"

            datos_informe.append({
                "PLACA": str(placa).upper(),
                "TIPO VH": str(vh['referencia'] if vh['referencia'] else vh['tipo']).upper(),
                "CAPACIDAD CARGA KG": round(capacidad_kg, 2),
                "CARGA/MES": round(total_carga_kg, 2),
                "# VIAJES REG.": num_viajes,
                "EFICIENCIA MEDIA CARGA": f"{round(eficiencia_carga, 2)}%",
                "KM RECORRIDOS": round(total_km, 2),
                "ESTANDAR km/gal": estandar_str,
                "RENDIMIENTO ACTUAL": round(rendimiento_actual, 2),
                "GALONES": round(total_galones, 3),
                "gal/km": gal_km,
                "COSTO PERIODO": round(total_costo, 2),
                "$/KG": round(costo_kg, 2),
                "CALIFICACION": calificacion
            })

        df = pd.DataFrame(datos_informe)

        output = io.BytesIO()
        with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
            df.to_excel(writer, index=False, sheet_name='Informe ACPM')
            worksheet = writer.sheets['Informe ACPM']
            for i, col in enumerate(df.columns):
                max_data_len = df[col].astype(str).map(len).max() if not df.empty else 0
                column_len = max(max_data_len, len(col)) + 4
                worksheet.set_column(i, i, column_len)

        output.seek(0)

        for intento in range(3):
            try:
                _registrar_auditoria_operativa(cur, 'GENERACION_INFORME_ACPM', {
                    'parametros': f"Desde {fecha_inicio} hasta {fecha_fin}",
                    'format': 'Excel',
                    'total_vehiculos': len(datos_informe)
                })
                mysql.connection.commit()
                break
            except Exception as aud_err:
                mysql.connection.rollback()
                if _es_error_concurrencia(aud_err) and intento < 2:
                    time.sleep(0.3 * (intento + 1))
                    continue
                print(f"Error Auditoría ACPM: {aud_err}")
                break

        nombre_archivo = f"Informe_Ejecutivo_ACPM_{fecha_inicio}_al_{fecha_fin}.xlsx"

        return send_file(
            output,
            as_attachment=True,
            download_name=nombre_archivo,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )

    except Exception as e:
        mysql.connection.rollback()
        flash(f"Ocurrió un error al construir y ensamblar el informe: {str(e)}", "danger")
        return redirect(url_for('flotacarga_operativa.index'))
    finally:
        cur.close()


@bp_flotacarga_operativa.route('/rutas/informe_desempeno', methods=['POST'])
@login_required_custom
@gestor_flota_required
def informe_desempeno():
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    fecha_inicio = request.form.get('fecha_inicio')
    fecha_fin = request.form.get('fecha_fin')
    objetivo_informe = request.form.get('objetivo_informe', 'ALL')

    if not fecha_inicio or not fecha_fin:
        flash("Las fechas de inicio y fin son obligatorias para generar el informe.", "danger")
        return redirect(url_for('flotacarga_operativa.index', modal='informe_parametros'))

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        query_vehiculos = """
            SELECT placa, tipo, referencia, caja_de_carga, `capacidad (kg)` as capacidad_kg,
                   limite_minimo_rend_combustible, limite_maximo_rend_combustible
            FROM vehiculos
            WHERE id_empresa = %s AND propiedad = 'Propio'
        """
        params_vehiculos = [empresa_id]

        if objetivo_informe.startswith('TIPO:'):
            query_vehiculos += " AND tipo = %s"
            params_vehiculos.append(objetivo_informe.split(':', 1)[1])
        elif objetivo_informe.startswith('PLACA:'):
            query_vehiculos += " AND placa = %s"
            params_vehiculos.append(objetivo_informe.split(':', 1)[1])

        query_vehiculos += " ORDER BY placa ASC"

        cur.execute(query_vehiculos, tuple(params_vehiculos))
        vehiculos = cur.fetchall()

        datos_informe = []
        resumen_global = {
            'total_carga': 0,
            'total_km': 0,
            'total_galones': 0,
            'total_costo': 0,
            'capacidad_teorica': 0
        }
        resumen_tipos = {}

        for vh in vehiculos:
            placa = vh['placa']
            tipo_vh = str(vh['referencia'] if vh.get('referencia') else vh['tipo']).upper()
            capacidad_kg = float(vh['capacidad_kg'] or 0)
            limite_min = float(vh['limite_minimo_rend_combustible'] or 0)
            limite_max = float(vh['limite_maximo_rend_combustible'] or 0)

            if tipo_vh not in resumen_tipos:
                resumen_tipos[tipo_vh] = {
                    'total_carga': 0,
                    'total_km': 0,
                    'total_galones': 0,
                    'total_costo': 0,
                    'capacidad_teorica': 0
                }

            estandar_str = f"{limite_min}-{limite_max}" if limite_min and limite_max else "N/A"

            cur.execute("""
                SELECT COUNT(id) as num_viajes, SUM(peso_evento) as total_carga_kg
                FROM bitacora_viajes_flotacarga
                WHERE id_empresa = %s AND placa = %s AND tipo_evento = 'INICIO_RUTA'
                  AND DATE(fecha_hora_inicio) BETWEEN %s AND %s
            """, (empresa_id, placa, fecha_inicio, fecha_fin))
            viajes_data = cur.fetchone()

            num_viajes = int(viajes_data['num_viajes'] or 0)
            total_carga_kg = float(viajes_data['total_carga_kg'] or 0)

            capacidad_total_teorica = num_viajes * capacidad_kg
            eficiencia_carga = (total_carga_kg / capacidad_total_teorica * 100) if capacidad_total_teorica > 0 else 0

            cur.execute("""
                SELECT SUM(galones_tanqueados) as total_galones, SUM(kilometraje_recorrido) as total_km
                FROM autorizaciones_tanqueo_flota
                WHERE id_empresa = %s AND placa = %s AND estatus_tanqueo = 'Completado'
                  AND DATE(fecha_hora) BETWEEN %s AND %s
            """, (empresa_id, placa, fecha_inicio, fecha_fin))
            tanqueos_data = cur.fetchone()

            total_costo = 0
            try:
                cur.execute("""
                    SELECT SUM(valor_tanqueo) as total_costo
                    FROM autorizaciones_tanqueo_flota
                    WHERE id_empresa = %s AND placa = %s AND estatus_tanqueo = 'Completado'
                      AND DATE(fecha_hora) BETWEEN %s AND %s
                """, (empresa_id, placa, fecha_inicio, fecha_fin))
                costo_data = cur.fetchone()
                total_costo = float(costo_data['total_costo'] or 0) if costo_data else 0
            except Exception:
                pass

            total_galones = float(tanqueos_data['total_galones'] or 0) if tanqueos_data else 0
            total_km = float(tanqueos_data['total_km'] or 0) if tanqueos_data else 0

            rendimiento_actual = round(total_km / total_galones, 2) if total_galones > 0 else 0
            gal_km = round(total_galones / total_km, 4) if total_km > 0 else 0
            costo_kg = round(total_costo / total_carga_kg, 2) if total_carga_kg > 0 else 0

            calificacion = "N/A"
            if limite_min > 0 and limite_max > 0 and rendimiento_actual > 0:
                if rendimiento_actual < limite_min:
                    calificacion = "MAL"
                elif limite_min <= rendimiento_actual <= limite_max:
                    calificacion = "REGULAR"
                else:
                    calificacion = "BIEN"

            datos_informe.append({
                "placa": str(placa).upper(),
                "tipo_vh": tipo_vh,
                "capacidad_kg": round(capacidad_kg, 2),
                "carga_mes": round(total_carga_kg, 2),
                "num_viajes": num_viajes,
                "eficiencia_carga": round(eficiencia_carga, 2),
                "total_km": round(total_km, 2),
                "estandar_str": estandar_str,
                "rendimiento_actual": round(rendimiento_actual, 2),
                "total_galones": round(total_galones, 3),
                "gal_km": gal_km,
                "total_costo": round(total_costo, 2),
                "costo_kg": round(costo_kg, 2),
                "calificacion": calificacion
            })

            resumen_global['total_carga'] += total_carga_kg
            resumen_global['total_km'] += total_km
            resumen_global['total_galones'] += total_galones
            resumen_global['total_costo'] += total_costo
            resumen_global['capacidad_teorica'] += capacidad_total_teorica

            resumen_tipos[tipo_vh]['total_carga'] += total_carga_kg
            resumen_tipos[tipo_vh]['total_km'] += total_km
            resumen_tipos[tipo_vh]['total_galones'] += total_galones
            resumen_tipos[tipo_vh]['total_costo'] += total_costo
            resumen_tipos[tipo_vh]['capacidad_teorica'] += capacidad_total_teorica

        for _, v in resumen_tipos.items():
            v['rendimiento_medio'] = round(v['total_km'] / v['total_galones'], 2) if v['total_galones'] > 0 else 0
            v['costo_kg'] = round(v['total_costo'] / v['total_carga'], 2) if v['total_carga'] > 0 else 0
            v['eficiencia'] = round(v['total_carga'] / v['capacidad_teorica'] * 100, 2) if v['capacidad_teorica'] > 0 else 0

        resumen_global['rendimiento_medio'] = (
            round(resumen_global['total_km'] / resumen_global['total_galones'], 2)
            if resumen_global['total_galones'] > 0 else 0
        )
        resumen_global['costo_kg'] = (
            round(resumen_global['total_costo'] / resumen_global['total_carga'], 2)
            if resumen_global['total_carga'] > 0 else 0
        )
        resumen_global['eficiencia'] = (
            round(resumen_global['total_carga'] / resumen_global['capacidad_teorica'] * 100, 2)
            if resumen_global['capacidad_teorica'] > 0 else 0
        )

        for intento in range(3):
            try:
                _registrar_auditoria_operativa(cur, 'GENERACION_INFORME_DESEMPENO', {
                    'parametros': f"Desde {fecha_inicio} hasta {fecha_fin} - Objetivo: {objetivo_informe}",
                    'format': 'Modal_En_Pantalla',
                    'total_vehiculos': len(datos_informe)
                })
                mysql.connection.commit()
                break
            except Exception as aud_err:
                mysql.connection.rollback()
                if _es_error_concurrencia(aud_err) and intento < 2:
                    time.sleep(0.3 * (intento + 1))
                    continue
                raise aud_err
    except Exception as e:
        mysql.connection.rollback()
        flash(f"Ocurrió un error al generar el informe: {str(e)}", "danger")
        return redirect(url_for('flotacarga_operativa.index'))
    finally:
        cur.close()

    ctx = _cargar_contexto_base_operativa(empresa_id)

    return render_template(
        'B_flotacarga_operativa.html',
        active_module='reporte_desempeno',
        modal_inicial='reporte_desempeno',
        fecha_inicio=fecha_inicio,
        fecha_fin=fecha_fin,
        datos_informe=datos_informe,
        resumen_global=resumen_global,
        resumen_tipos=resumen_tipos,
        **ctx
    )


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_flotacarga_operativa.after_request
def aplicar_cabeceras_anticache_operativa(response):
    """
    Garantiza cabeceras HTTP anti-caché en vistas HTML y respuestas JSON de
    telemetría GPS y rutas sin interferir con descargas binarias PDF o Excel.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response