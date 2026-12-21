# MÓDULO: FLOTA-CARGA | SUBMÓDULO: AUDITORIAS_PESV | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/C_bp_auditorias_PESV.py
import io
import json
import time
from functools import wraps
from datetime import datetime, timedelta

import MySQLdb
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    request,
    session,
    redirect,
    url_for,
    flash,
    send_file,
    jsonify
)
from reportlab.pdfgen import canvas
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

bp_auditorias_pesv = Blueprint(
    'auditorias_pesv',
    __name__,
    url_prefix='/gestor_flota/pesv_bp/auditorias'
)


def _es_error_concurrencia(err):
    if isinstance(err, MySQLdb.OperationalError) and err.args and err.args[0] in (1213, 1205):
        return True
    txt = str(err).lower()
    return ('1213' in txt) or ('1205' in txt) or ('deadlock' in txt) or ('lock wait timeout' in txt)


def _es_solicitud_api_auditorias_pesv():
    return (
        request.path.startswith('/gestor_flota/pesv_bp/auditorias/api/')
        or request.path.startswith('/api/')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


# ==============================================================================
# AUDITORÍA GLOBAL TRANSACCIONAL ATÓMICA BQA-ONE (ESQUEMA ESTRICTO LEY 8)
# ==============================================================================
def _registrar_auditoria_pesv(cur, accion, detalle_dict, nit_empresa=None):
    """
    Registra atómicamente cada mutación de Auditorías PESV en la tabla oficial
    registro_operaciones_bqa_one, resolviendo empresa, usuario y cédula desde BD
    si faltaran en sesión y enmascarando datos sensibles (Ley 8).
    """
    empresa_id = str(nit_empresa or session.get('empresa_id') or session.get('nit') or '0').strip()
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
            if isinstance(row_u, dict):
                if not usuario_nombre and row_u.get('nombre'):
                    usuario_nombre = str(row_u['nombre']).strip()
                if (not cedula_usr or cedula_usr == 'N/A') and row_u.get('cedula'):
                    cedula_usr = str(row_u['cedula']).strip()
            else:
                if not usuario_nombre and len(row_u) > 0 and row_u[0]:
                    usuario_nombre = str(row_u[0]).strip()
                if (not cedula_usr or cedula_usr == 'N/A') and len(row_u) > 1 and row_u[1]:
                    cedula_usr = str(row_u[1]).strip()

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

    if not cedula_usr:
        cedula_usr = str(usuario_id or 'N/A').strip()

    payload = {'accion': accion}
    if isinstance(detalle_dict, dict):
        for k, v in detalle_dict.items():
            k_low = str(k).lower()
            if 'password' in k_low or 'clave' in k_low:
                payload[k] = '***PROTEGIDO***'
            elif isinstance(v, str) and (v.startswith('data:image') or len(v) > 4000):
                continue
            else:
                payload[k] = v
    else:
        payload['detalle'] = str(detalle_dict)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        empresa_nombre or 'Sistema',
        empresa_id or '0',
        'C_bp_auditorias_PESV.py',
        'auditorias_pesv',
        json.dumps(payload, ensure_ascii=False, default=str),
        usuario_nombre or 'Sistema',
        cedula_usr or 'N/A'
    ))


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA PESV (PAQUETE FLOTA-CARGA + ROL GRANULAR)
# ==============================================================================
def pesv_required(f):
    """
    Valida en dos capas desacopladas de tipo_empresa:
    1. Capa Inquilino (Plug & Play): Que la empresa tenga activo el paquete SaaS
       'FLOTA-CARGA' (o submódulo compatible 'pesv'), respetando el bypass
       corporativo del Super-Tenant 901811727.
    2. Capa Rol Operativo y Permiso Granular:
       - Perfiles directos autorizados: controlador_pesv, controlador_flotacarga,
         gestor_flotacarga, controlador_transportecarga y admin_general.
       - Perfil administrador_operaciones: ÚNICAMENTE si posee habilitado el
         switch granular 'controlador_pesv' en su sesión.
       - Perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        # 1. Validación de Paquete SaaS Plug & Play ('FLOTA-CARGA')
        if not (empresa_tiene_paquete_activo('FLOTA-CARGA') or empresa_tiene_paquete_activo('pesv')):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA / PESV.'
            if _es_solicitud_api_auditorias_pesv():
                return jsonify({
                    'success': False,
                    'status': 'error',
                    'error': msg_pkg,
                    'message': msg_pkg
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
            'controlador_pesv',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga'
        }
        perfiles_directos_autorizados = {
            'controlador_pesv',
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
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_pesv'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: Se requiere permiso de Controlador de Seguridad Vial (PESV) para ingresar a Auditorías.'
            if _es_solicitud_api_auditorias_pesv():
                return jsonify({
                    'success': False,
                    'status': 'error',
                    'error': msg_rol,
                    'message': msg_rol
                }), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# RUTAS DEL SUB-SUBMÓDULO DE AUDITORÍAS PESV
# ==============================================================================
@bp_auditorias_pesv.route('/', methods=['GET'])
@login_required_custom
@pesv_required
def index_auditorias():
    """
    Lista el historial de auditorías de flota realizadas por el controlador
    y prepara los datos para el formulario de nueva inspección con aislamiento
    multi-tenant estricto (Ley 1 y Ley 5).
    """
    nit_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_activo = str(session.get('nit') or nit_empresa).strip()

    auditorias = []
    vehiculos = []
    conductores = []

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # 1. Obtener historial de auditorías de la empresa
        try:
            cur.execute("""
                SELECT id, fecha_auditoria, placa_vehiculo, nombre_conductor,
                       resultado_general, auditor, observaciones
                FROM auditorias_pesv
                WHERE id_empresa = %s
                ORDER BY fecha_auditoria DESC
            """, (nit_empresa,))
            auditorias = cur.fetchall()
        except Exception as e:
            print(f"Aviso - No se pudieron cargar auditorías: {e}")

        # 2. Obtener lista de vehículos del inquilino
        try:
            cur.execute(
                "SELECT DISTINCT placa FROM vehiculos WHERE id_empresa = %s ORDER BY placa ASC",
                (nit_empresa,)
            )
            vehiculos = cur.fetchall()
        except Exception as e:
            print(f"Aviso - No se pudieron cargar vehículos: {e}")

        # 3. Obtener lista de conductores del inquilino
        try:
            cur.execute(
                "SELECT nombre, cedula FROM conductores_carga WHERE id_empresa = %s ORDER BY nombre ASC",
                (nit_empresa,)
            )
            conductores = cur.fetchall()
        except Exception as e:
            print(f"Aviso - No se pudieron cargar conductores: {e}")
    finally:
        if cur:
            cur.close()

    nombre_usr = session.get('nombre', 'Usuario')
    return render_template(
        'C_auditorias_PESV.html',
        nit=nit_activo,
        empresa=session.get('empresa', 'Empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        auditorias=auditorias,
        vehiculos=vehiculos,
        conductores=conductores,
        active_module='auditorias',
        url_volver_pesv=url_for('controlador_pesv.index_pesv'),
        url_volver_hub='/hub_administracion/dashboard'
    )


@bp_auditorias_pesv.route('/guardar', methods=['POST'])
@login_required_custom
@pesv_required
def guardar_auditoria():
    """
    Procesa el formulario de inspección y guarda la auditoría en la base de datos
    con bloqueo pesimista, reintentos ante deadlocks y auditoría global BQA-ONE.
    """
    nit_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    auditor = str(session.get('nombre') or 'Auditor').strip()

    placa = str(request.form.get('placa_vehiculo', '')).strip().upper()
    conductor = str(request.form.get('nombre_conductor', '')).strip()
    doc_vigentes = 'SI' if str(request.form.get('documentos_vigentes', 'NO')).strip().upper() == 'SI' else 'NO'
    mecanica_ok = 'SI' if str(request.form.get('estado_mecanico', 'NO')).strip().upper() == 'SI' else 'NO'
    aptitud_ok = 'SI' if str(request.form.get('aptitud_operativa', 'NO')).strip().upper() == 'SI' else 'NO'
    observaciones = str(request.form.get('observaciones', '')).strip()

    if not nit_empresa or not placa or not conductor:
        flash('Debe seleccionar el vehículo y el conductor para registrar la auditoría.', 'warning')
        return redirect(url_for('auditorias_pesv.index_auditorias'))

    resultado = 'APROBADO' if (doc_vigentes == 'SI' and mecanica_ok == 'SI' and aptitud_ok == 'SI') else 'RECHAZADO'

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # Bloqueo pesimista sobre el vehículo del inquilino (Ley 1 + Ley 5)
            cur.execute(
                "SELECT id FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1 FOR UPDATE",
                (placa, nit_empresa)
            )
            if not cur.fetchone():
                mysql.connection.rollback()
                flash('El vehículo seleccionado no pertenece a su empresa.', 'danger')
                return redirect(url_for('auditorias_pesv.index_auditorias'))

            cur.execute("""
                INSERT INTO auditorias_pesv
                (id_empresa, placa_vehiculo, nombre_conductor, auditor,
                 documentos_vigentes, estado_mecanico, aptitud_operativa,
                 resultado_general, observaciones, fecha_auditoria)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            """, (
                nit_empresa,
                placa,
                conductor,
                auditor,
                doc_vigentes,
                mecanica_ok,
                aptitud_ok,
                resultado,
                observaciones
            ))
            id_auditoria_nueva = cur.lastrowid

            _registrar_auditoria_pesv(
                cur,
                'REGISTRAR_AUDITORIA_PESV',
                {
                    'id_auditoria': id_auditoria_nueva,
                    'placa_vehiculo': placa,
                    'nombre_conductor': conductor,
                    'documentos_vigentes': doc_vigentes,
                    'estado_mecanico': mecanica_ok,
                    'aptitud_operativa': aptitud_ok,
                    'resultado_general': resultado
                },
                nit_empresa=nit_empresa
            )

            mysql.connection.commit()
            flash('Auditoría PESV registrada y guardada exitosamente.', 'success')
            return redirect(url_for('auditorias_pesv.index_auditorias'))

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            print(f"Error guardando auditoría de flota: {e}")
            flash('Ocurrió un error interno al guardar la auditoría. Intente nuevamente.', 'danger')
            return redirect(url_for('auditorias_pesv.index_auditorias'))
        finally:
            if cur:
                cur.close()

    return redirect(url_for('auditorias_pesv.index_auditorias'))


@bp_auditorias_pesv.route('/descargar_pdf/<int:id_auditoria>', methods=['GET'])
@login_required_custom
@pesv_required
def descargar_pdf(id_auditoria):
    """
    Genera y retorna un documento PDF automatizado con el reporte de la auditoría,
    validando aislamiento multi-tenant estricto (Ley 1).
    """
    nit_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT * FROM auditorias_pesv
            WHERE id = %s AND id_empresa = %s
            LIMIT 1
        """, (id_auditoria, nit_empresa))
        auditoria = cur.fetchone()
    except Exception as e:
        print(f"Error consultando auditoría PESV para PDF: {e}")
        auditoria = None
    finally:
        if cur:
            cur.close()

    if not auditoria:
        flash('La auditoría solicitada no existe o no tiene permisos para acceder a ella.', 'danger')
        return redirect(url_for('auditorias_pesv.index_auditorias'))

    try:
        buffer = io.BytesIO()
        p = canvas.Canvas(buffer, pagesize=letter)
        width, height = letter

        auditor_nom = str(auditoria.get('auditor') or 'Auditor')
        placa_veh = str(auditoria.get('placa_vehiculo') or 'N/A')
        conductor_nom = str(auditoria.get('nombre_conductor') or 'N/A')
        doc_vig = str(auditoria.get('documentos_vigentes') or 'NO')
        est_mec = str(auditoria.get('estado_mecanico') or 'NO')
        apt_op = str(auditoria.get('aptitud_operativa') or 'NO')
        res_gen = str(auditoria.get('resultado_general') or 'RECHAZADO')

        p.setFont("Helvetica-Bold", 18)
        p.setFillColor(colors.HexColor("#015249"))
        p.drawString(50, height - 60, "INFORME DE AUDITORÍA PESV")

        p.setFont("Helvetica", 11)
        p.setFillColor(colors.black)
        p.drawString(50, height - 90, f"Empresa Operadora: {session.get('empresa', 'Empresa')}")
        p.drawString(50, height - 110, f"NIT: {nit_empresa}")
        p.drawString(50, height - 130, f"Fecha de Auditoría: {auditoria.get('fecha_auditoria')}")
        p.drawString(50, height - 150, f"Auditor Responsable: {auditor_nom}")

        p.setLineWidth(1)
        p.setStrokeColor(colors.HexColor("#e5e7eb"))
        p.line(50, height - 165, width - 50, height - 165)

        p.setFont("Helvetica-Bold", 14)
        p.setFillColor(colors.HexColor("#015249"))
        p.drawString(50, height - 195, "Identificación Operativa")

        p.setFont("Helvetica", 11)
        p.setFillColor(colors.black)
        p.drawString(50, height - 220, f"Vehículo Inspeccionado (Placa): {placa_veh}")
        p.drawString(50, height - 240, f"Conductor Evaluado: {conductor_nom}")

        p.setFont("Helvetica-Bold", 14)
        p.setFillColor(colors.HexColor("#015249"))
        p.drawString(50, height - 280, "Puntos de Control Normativo")

        p.setFont("Helvetica", 11)
        p.setFillColor(colors.black)
        p.drawString(50, height - 305, f"1. Documentación Obligatoria Vigente (SOAT, RTM): {doc_vig}")
        p.drawString(50, height - 325, f"2. Estado Mecánico y Preoperacional Diario: {est_mec}")
        p.drawString(50, height - 345, f"3. Aptitud Operativa y Comportamiento Humano: {apt_op}")

        p.setFont("Helvetica-Bold", 16)
        color_resultado = colors.HexColor("#059669") if res_gen == 'APROBADO' else colors.HexColor("#dc2626")
        p.setFillColor(color_resultado)
        p.drawString(50, height - 395, f"DICTAMEN FINAL: {res_gen}")

        p.setFillColor(colors.black)
        p.setFont("Helvetica-Bold", 12)
        p.drawString(50, height - 440, "Observaciones y Hallazgos Registrados:")

        p.setFont("Helvetica", 10)
        observaciones_texto = auditoria.get('observaciones')
        if not observaciones_texto or str(observaciones_texto).strip() == '':
            observaciones_texto = "Ninguna observación registrada."

        texto_dinamico = p.beginText(50, height - 465)
        texto_dinamico.setFont("Helvetica", 10)

        for linea in str(observaciones_texto).split('\n'):
            if not linea:
                texto_dinamico.textLine('')
                continue
            fragmentos = [linea[i:i + 90] for i in range(0, len(linea), 90)]
            for frag in fragmentos:
                texto_dinamico.textLine(frag)

        p.drawText(texto_dinamico)

        p.setStrokeColor(colors.black)
        p.line(50, 150, 250, 150)
        p.setFont("Helvetica-Bold", 10)
        p.drawString(50, 135, f"Firma: {auditor_nom}")
        p.setFont("Helvetica", 9)
        p.drawString(50, 120, "Controlador PESV / BQA-ONE")

        p.setFillColor(colors.HexColor("#6b7280"))
        p.drawCentredString(width / 2, 30, "Documento generado automáticamente a través del Motor Operativo BQA-ONE (Energix360)")

        p.showPage()
        p.save()
        buffer.seek(0)

        fecha_aud = auditoria.get('fecha_auditoria')
        fecha_fmt = (
            fecha_aud.strftime('%Y%m%d')
            if hasattr(fecha_aud, 'strftime')
            else str(fecha_aud or '')[:10].replace('-', '')
        ) or datetime.now().strftime('%Y%m%d')

        return send_file(
            buffer,
            as_attachment=True,
            download_name=f"Reporte_Auditoria_PESV_{placa_veh}_{fecha_fmt}.pdf",
            mimetype='application/pdf'
        )

    except Exception as e:
        print(f"Error crítico construyendo PDF de auditoría PESV: {e}")
        flash('El generador de informes no pudo construir el documento. Por favor intente más tarde.', 'danger')
        return redirect(url_for('auditorias_pesv.index_auditorias'))


# ==============================================================================
# VERIFICACIÓN DE DOCUMENTOS (PARQUE AUTOMOTOR Y CONDUCTORES)
# ==============================================================================
@bp_auditorias_pesv.route('/verificacion_documentos', methods=['GET'])
@login_required_custom
@pesv_required
def verificacion_documentos():
    nit_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_activo = str(session.get('nit') or nit_empresa).strip()
    documentos_pendientes = []

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # 1. Vehículos de Carga del inquilino
        try:
            cur.execute("""
                SELECT id, placa, estado_soat, estado_tecnomecanica, estado_poliza_rce,
                       ruta_soat, ruta_tecnomecanica, ruta_poliza_rce
                FROM vehiculos
                WHERE id_empresa = %s
            """, (nit_empresa,))
            for v in cur.fetchall():
                if v.get('estado_soat') == 'Actualizado' and v.get('ruta_soat'):
                    documentos_pendientes.append({
                        "tipo": "vehiculo_carga",
                        "id": v['id'],
                        "identificador": v['placa'],
                        "doc_nombre": "SOAT",
                        "clave": "estado_soat",
                        "ruta": v['ruta_soat']
                    })
                if v.get('estado_tecnomecanica') == 'Actualizado' and v.get('ruta_tecnomecanica'):
                    documentos_pendientes.append({
                        "tipo": "vehiculo_carga",
                        "id": v['id'],
                        "identificador": v['placa'],
                        "doc_nombre": "Tecnomecánica",
                        "clave": "estado_tecnomecanica",
                        "ruta": v['ruta_tecnomecanica']
                    })
                if v.get('estado_poliza_rce') == 'Actualizado' and v.get('ruta_poliza_rce'):
                    documentos_pendientes.append({
                        "tipo": "vehiculo_carga",
                        "id": v['id'],
                        "identificador": v['placa'],
                        "doc_nombre": "Póliza RCE",
                        "clave": "estado_poliza_rce",
                        "ruta": v['ruta_poliza_rce']
                    })
        except Exception as e:
            print(f"Aviso - Error consultando vehículos carga: {e}")

        # 2. Conductores de Carga del inquilino
        try:
            cur.execute("""
                SELECT id, cedula, nombre, estado_licencia, estado_seguridad_social,
                       ruta_pdf_licencia, ruta_pdf_seguridad_social
                FROM conductores_carga
                WHERE id_empresa = %s
            """, (nit_empresa,))
            for c in cur.fetchall():
                if c.get('estado_licencia') == 'Actualizado' and c.get('ruta_pdf_licencia'):
                    documentos_pendientes.append({
                        "tipo": "conductor_carga",
                        "id": c['id'],
                        "identificador": f"{c['nombre']} ({c['cedula']})",
                        "doc_nombre": "Licencia de Conducción",
                        "clave": "estado_licencia",
                        "ruta": c['ruta_pdf_licencia']
                    })
                if c.get('estado_seguridad_social') == 'Actualizado' and c.get('ruta_pdf_seguridad_social'):
                    documentos_pendientes.append({
                        "tipo": "conductor_carga",
                        "id": c['id'],
                        "identificador": f"{c['nombre']} ({c['cedula']})",
                        "doc_nombre": "Seguridad Social",
                        "clave": "estado_seguridad_social",
                        "ruta": c['ruta_pdf_seguridad_social']
                    })
        except Exception as e:
            print(f"Aviso - Error consultando conductores carga: {e}")
    finally:
        if cur:
            cur.close()

    nombre_usr = session.get('nombre', 'Usuario')
    return render_template(
        'C_auditorias_PESV.html',
        nit=nit_activo,
        empresa=session.get('empresa', 'Empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        documentos_pendientes=documentos_pendientes,
        active_module='verificacion',
        url_volver_pesv=url_for('controlador_pesv.index_pesv'),
        url_volver_hub='/hub_administracion/dashboard'
    )


@bp_auditorias_pesv.route('/dictaminar_documento', methods=['POST'])
@login_required_custom
@pesv_required
def dictaminar_documento():
    nit_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_entidad = str(request.form.get('tipo_entidad') or '').strip()
    entidad_id = str(request.form.get('entidad_id') or '').strip()
    clave_estado = str(request.form.get('clave_estado') or '').strip()
    dictamen = str(request.form.get('dictamen') or '').strip()

    if not all([nit_empresa, tipo_entidad, entidad_id, clave_estado, dictamen]):
        flash("Datos incompletos para el dictamen.", "danger")
        return redirect(url_for('auditorias_pesv.verificacion_documentos'))

    if dictamen not in ('Verificado', 'No Conforme'):
        flash("Dictamen no válido.", "danger")
        return redirect(url_for('auditorias_pesv.verificacion_documentos'))

    columnas_permitidas = {
        'vehiculo_carga': ('vehiculos', {'estado_soat', 'estado_tecnomecanica', 'estado_poliza_rce'}),
        'conductor_carga': ('conductores_carga', {'estado_licencia', 'estado_seguridad_social'})
    }

    if tipo_entidad not in columnas_permitidas:
        flash("Tipo de entidad no válido.", "danger")
        return redirect(url_for('auditorias_pesv.verificacion_documentos'))

    tabla, cols_validas = columnas_permitidas[tipo_entidad]
    if clave_estado not in cols_validas:
        flash("Campo documental no válido.", "danger")
        return redirect(url_for('auditorias_pesv.verificacion_documentos'))

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()

            cur.execute(
                f"SELECT id FROM {tabla} WHERE id = %s AND id_empresa = %s FOR UPDATE",
                (entidad_id, nit_empresa)
            )
            if not cur.fetchone():
                mysql.connection.rollback()
                flash("Registro no encontrado o no pertenece a su empresa.", "danger")
                return redirect(url_for('auditorias_pesv.verificacion_documentos'))

            cur.execute(
                f"UPDATE {tabla} SET {clave_estado} = %s WHERE id = %s AND id_empresa = %s",
                (dictamen, entidad_id, nit_empresa)
            )

            _registrar_auditoria_pesv(
                cur,
                'DICTAMINAR_DOCUMENTO_PESV',
                {
                    'tipo_entidad': tipo_entidad,
                    'tabla': tabla,
                    'entidad_id': entidad_id,
                    'clave_estado': clave_estado,
                    'dictamen': dictamen
                },
                nit_empresa=nit_empresa
            )

            mysql.connection.commit()
            flash(
                f"Documento auditado correctamente. Estado: {dictamen}",
                "success" if dictamen == 'Verificado' else "warning"
            )
            return redirect(url_for('auditorias_pesv.verificacion_documentos'))

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            print(f"Error al dictaminar documento: {e}")
            flash("Error en base de datos al guardar el dictamen.", "danger")
            return redirect(url_for('auditorias_pesv.verificacion_documentos'))
        finally:
            if cur:
                cur.close()

    return redirect(url_for('auditorias_pesv.verificacion_documentos'))


# ==============================================================================
# CONSULTA DE PREOPERACIONALES CONSOLIDADA (PARQUE AUTOMOTOR DEL INQUILINO)
# ==============================================================================
@bp_auditorias_pesv.route('/preoperacionales', methods=['GET'])
@login_required_custom
@pesv_required
def consulta_preoperacionales():
    nit_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_activo = str(session.get('nit') or nit_empresa).strip()
    fecha_inicio = request.args.get('fecha_inicio', (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d'))
    fecha_fin = request.args.get('fecha_fin', datetime.now().strftime('%Y-%m-%d'))
    placa_filtro = request.args.get('placa', 'todas')

    vehiculos_historicos = []
    inspecciones = []

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        try:
            cur.execute(
                "SELECT DISTINCT placa FROM vehiculos WHERE id_empresa = %s ORDER BY placa ASC",
                (nit_empresa,)
            )
            vehiculos_historicos = cur.fetchall()
        except Exception as e:
            print(f"Aviso - No se pudo consultar vehículos de carga: {e}")

        try:
            query = """
                SELECT id_inspeccion, consecutivo_anual, fecha_inspeccion, hora_inspeccion,
                       placa_vehiculo, nombre_conductor, vehiculo_aprobado
                FROM inspeccion_preoperacional
                WHERE id_empresa = %s AND fecha_inspeccion BETWEEN %s AND %s
            """
            params = [nit_empresa, fecha_inicio, fecha_fin]

            if placa_filtro and placa_filtro != 'todas':
                query += " AND placa_vehiculo = %s"
                params.append(placa_filtro)

            query += " ORDER BY fecha_inspeccion DESC, hora_inspeccion DESC"

            cur.execute(query, tuple(params))
            inspecciones = cur.fetchall()
        except Exception as e:
            print(f"Error consultando preoperacionales PESV: {e}")
    finally:
        if cur:
            cur.close()

    nombre_usr = session.get('nombre', 'Usuario')
    return render_template(
        'C_auditorias_PESV.html',
        nit=nit_activo,
        empresa=session.get('empresa', 'Empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        active_module='preoperacionales',
        inspecciones=inspecciones,
        vehiculos_historicos=vehiculos_historicos,
        filtros={'fecha_inicio': fecha_inicio, 'fecha_fin': fecha_fin, 'placa': placa_filtro},
        url_volver_pesv=url_for('controlador_pesv.index_pesv'),
        url_volver_hub='/hub_administracion/dashboard'
    )


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_auditorias_pesv.after_request
def aplicar_cabeceras_anticache_auditorias_pesv(response):
    """
    Garantiza cabeceras HTTP anti-caché en vistas HTML y respuestas JSON de
    Auditorías PESV sin interferir con la descarga binaria de reportes PDF.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response