# MÓDULO: WMS | SUBMÓDULO: VERIFICADOR_BODEGAS | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_verificador_bodegas.py
import time
import json
from functools import wraps

import MySQLdb
import MySQLdb.cursors
from flask import Blueprint, render_template, session, redirect, url_for, flash, request, jsonify

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

bp_verificador_bodegas = Blueprint('verificador_bodegas', __name__)


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA WMS (PAQUETE PLUG & PLAY + ROL AUDITOR)
# ==============================================================================
def _es_solicitud_api_verif_wms():
    return (
        request.path.startswith('/api/')
        or request.method in ('POST', 'PUT', 'DELETE')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def verificador_bodegas_required(f):
    """
    Valida en dos capas:
    1. Que el inquilino tenga activo el paquete SaaS 'WMS' (con bypass corporativo 901811727).
    2. Que el perfil en sesión esté autorizado para auditar en muelle WMS:
       - verificador_bodegas / verificador_logistica / verificador / supervisor
       - controlador_bodegas / controlador_logistica / admin_general
       - administrador_operaciones ÚNICAMENTE si posee el switch granular 'controlador_bodegas'
       - perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)

        if not es_corporativo and not empresa_tiene_paquete_activo('WMS'):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete WMS.'
            if _es_solicitud_api_verif_wms():
                return jsonify({'status': 'error', 'error': msg_pkg, 'message': msg_pkg}), 403
            flash(msg_pkg, 'danger')
            return redirect(url_for('panel_principal'))

        autorizado = False
        if es_corporativo:
            if perfil in (
                'gerente_bqa',
                'webmaster',
                'webmaster_admin',
                'webmaster_baqone',
                'admin_general',
                'controlador_bodegas',
                'controlador_logistica',
                'verificador_bodegas',
                'verificador_logistica',
                'verificador',
                'supervisor'
            ):
                autorizado = True

        if perfil in (
            'verificador_bodegas',
            'verificador_logistica',
            'verificador',
            'supervisor',
            'controlador_bodegas',
            'controlador_logistica',
            'admin_general'
        ):
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_bodegas'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: No tiene permisos operativos para acceder al módulo Verificador de Bodegas (WMS).'
            if _es_solicitud_api_verif_wms():
                return jsonify({'status': 'error', 'error': msg_rol, 'message': msg_rol}), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# HELPERS DE CONCURRENCIA, HEARTBEAT Y AUDITORÍA GLOBAL BQA-ONE (LEYES 1, 5 Y 8)
# ==============================================================================
def _es_error_concurrencia(err):
    if isinstance(err, MySQLdb.OperationalError) and err.args and err.args[0] in (1213, 1205):
        return True
    txt = str(err).lower()
    return ('1213' in txt) or ('1205' in txt) or ('deadlock' in txt) or ('lock wait timeout' in txt)


def _registrar_heartbeat_verificador(cur, usuario_id, empresa_id):
    """Registra latido en monitoreo_actividad validando pertenencia multi-tenant del usuario."""
    if not usuario_id or not empresa_id:
        return
    cur.execute("""
        INSERT INTO monitoreo_actividad (id_usuario, ultima_actividad)
        SELECT id, NOW() FROM usuarios WHERE id = %s AND empresa_id = %s
        ON DUPLICATE KEY UPDATE ultima_actividad = NOW()
    """, (usuario_id, empresa_id))


def _registrar_auditoria_verificador(cur, accion, datos_raw):
    """
    Registra atómicamente cada mutación del módulo Verificador en `registro_operaciones_bqa_one`
    cumpliendo estrictamente con las columnas autorizadas por la Ley 8.
    """
    emp_id_str = str(session.get('empresa_id') or session.get('nit') or '0').strip() or '0'
    empresa_nombre = str(session.get('empresa') or '').strip()
    usuario_nombre = str(session.get('nombre') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()

    if (not usuario_nombre or not cedula_usr or cedula_usr == 'N/A') and session.get('usuario_id') and emp_id_str != '0':
        cur.execute(
            "SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (session.get('usuario_id'), emp_id_str)
        )
        row_u = cur.fetchone()
        if row_u:
            if isinstance(row_u, dict):
                if not cedula_usr or cedula_usr == 'N/A':
                    cedula_usr = str(row_u.get('cedula') or 'N/A').strip()
                if not usuario_nombre and row_u.get('nombre'):
                    usuario_nombre = str(row_u['nombre']).strip()
            else:
                if not cedula_usr or cedula_usr == 'N/A':
                    cedula_usr = str(row_u[0] or 'N/A').strip()
                if not usuario_nombre and len(row_u) > 1 and row_u[1]:
                    usuario_nombre = str(row_u[1]).strip()

    if not empresa_nombre and emp_id_str != '0':
        cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (emp_id_str,))
        row_e = cur.fetchone()
        if row_e:
            empresa_nombre = str(row_e['nombre_comercial'] if isinstance(row_e, dict) else row_e[0] or '').strip()

    if not cedula_usr:
        cedula_usr = str(session.get('usuario_id') or 'N/A')

    if isinstance(datos_raw, dict):
        payload_dict = {}
        for k, v in datos_raw.items():
            k_low = str(k).lower()
            if k_low in ('password', 'clave', 'usuario_password', 'csrf_token'):
                payload_dict[k] = '***PROTEGIDO***'
            elif k_low == 'firma_verificador' or (isinstance(v, str) and (v.startswith('data:image') or len(v) > 4000)):
                continue
            else:
                payload_dict[k] = v
    else:
        payload_dict = {'detalle': str(datos_raw)}

    payload_dict['accion'] = accion
    payload_json = json.dumps(payload_dict, ensure_ascii=False, default=str)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        empresa_nombre or 'Sistema',
        emp_id_str,
        'WMS_Verificador',
        'B_bp_verificador_bodegas.py',
        payload_json,
        usuario_nombre or 'Sistema',
        cedula_usr
    ))


# ==============================================================================
# VISTA PRINCIPAL (VERIFICADOR EN CAMPO)
# ==============================================================================
@bp_verificador_bodegas.route('/B_verificador_bodegas.html')
@login_required_custom
@verificador_bodegas_required
def bodega_verificador():
    nit = str(session.get('nit') or session.get('empresa_id') or '').strip()
    nombre_usr = session.get('nombre', 'Verificador')
    return render_template(
        'B_verificador_bodegas.html',
        usuario=nombre_usr,
        nombre=nombre_usr,
        empresa=session.get('empresa', 'Empresa'),
        nit=nit,
        url_volver_hub='/hub_administracion/dashboard'
    )


# ==============================================================================
# APIs DE VERIFICACIÓN (ÓRDENES LISTAS PARA AUDITAR)
# ==============================================================================
@bp_verificador_bodegas.route('/api/verificador/ordenes')
@login_required_custom
@verificador_bodegas_required
def verificador_ordenes():
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # --- HEARTBEAT VERIFICADOR (Manejo de Fricciones / Deadlocks) ---
        for intento in range(3):
            try:
                _registrar_heartbeat_verificador(cur, usuario_id, empresa_id)
                mysql.connection.commit()
                break
            except Exception as e:
                mysql.connection.rollback()
                if _es_error_concurrencia(e) and intento < 2:
                    time.sleep(0.4 * (intento + 1))
                    continue
                break

        # Refresco de snapshot InnoDB previo a lectura en tiempo real (Ley 5)
        mysql.connection.commit()

        # Calcula el total real de ítems de la orden en bodega (incluyendo los que siguen en picking)
        # y mantiene visibles las órdenes con ítems ALISTADO o 100% verificadas pendientes de firma
        cur.execute("""
            SELECT
                p.numero_orden_origen AS orden,
                MAX(p.zona) AS zona,
                MAX(p.secuencia_alistamiento) AS secuencia,
                COUNT(p.id) AS total_items,
                CAST(SUM(CASE WHEN p.estado_actividad IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) AS SIGNED) AS items_verificados,
                CAST(SUM(CASE WHEN p.estado_actividad = 'ALISTADO' THEN 1 ELSE 0 END) AS SIGNED) AS items_por_verificar,
                CAST(SUM(CASE WHEN p.estado_actividad IS NULL OR p.estado_actividad NOT IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) AS SIGNED) AS items_en_picking,
                CAST(SUM(CASE WHEN p.estado_actividad IN ('DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) AS SIGNED) AS items_despachados,
                IFNULL(MAX(adf.tiene_firma_verif), 0) AS tiene_firma_verif
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa,
                       numero_orden,
                       MAX(CASE WHEN firma_verificador IS NOT NULL AND TRIM(firma_verificador) != '' THEN 1 ELSE 0 END) AS tiene_firma_verif
                FROM actas_despacho_flotacarga
                WHERE id_empresa = %s
                GROUP BY id_empresa, numero_orden
            ) adf ON p.numero_orden_origen = adf.numero_orden AND p.id_empresa = adf.id_empresa
            WHERE p.id_empresa = %s
              AND p.puerta_asignada IS NOT NULL
            GROUP BY p.numero_orden_origen
            HAVING items_despachados = 0
               AND (items_por_verificar > 0 OR (items_verificados = total_items AND total_items > 0 AND tiene_firma_verif = 0))
            ORDER BY secuencia ASC, orden ASC
        """, (empresa_id, empresa_id))
        data = cur.fetchall()
        return jsonify(data)
    except Exception as e:
        print(f"Error verificador ordenes: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_verificador_bodegas.route('/api/verificador/items_orden/<orden>')
@login_required_custom
@verificador_bodegas_required
def verificador_items_orden(orden):
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # --- HEARTBEAT VERIFICADOR ---
        for intento in range(3):
            try:
                _registrar_heartbeat_verificador(cur, usuario_id, empresa_id)
                mysql.connection.commit()
                break
            except Exception as e:
                mysql.connection.rollback()
                if _es_error_concurrencia(e) and intento < 2:
                    time.sleep(0.4 * (intento + 1))
                    continue
                break

        # Refresco de snapshot InnoDB previo a lectura en tiempo real (Ley 5)
        mysql.connection.commit()

        # Retorna todas las líneas activas de la orden para que el frontend conozca exactamente
        # cuántas siguen en alistamiento y bloquee el sello prematuro hasta completar el 100%
        cur.execute("""
            SELECT
                p.id, p.codigo_producto, p.descripcion_producto, p.marca, p.zona, p.numero_orden_origen,
                IFNULL(prod.ean, '') AS ean_producto,
                IFNULL(prod.sku, '') AS sku_producto,
                p.cajas_calculadas AS ped_cajas, p.unidades_calculadas AS ped_unidades,
                p.cajas_alistadas AS req_cajas, p.unidades_alistadas AS req_unidades,
                p.cajas_verificadas AS act_cajas, p.unidades_verificadas AS act_unidades,
                p.estado_actividad, p.puerta_asignada, p.novedad_alistamiento,
                p.nombre_auxiliar_asignado,
                IFNULL(prod.unidad_embalaje, 'UND') AS unidad_embalaje,
                CASE
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 'Caso A'
                    WHEN p.codigo_producto = 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 'Caso B'
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca = 'NO EN BASE DE DATOS' THEN 'Caso C'
                    ELSE 'Caso D'
                END AS tipo_caso
            FROM picking_importacion_raw p
            LEFT JOIN productos prod
                ON (TRIM(p.codigo_producto) = prod.ean OR TRIM(p.codigo_producto) = prod.sku)
                AND p.id_empresa = prod.id_empresa
            LEFT JOIN configuracion_rutas_picking crp
                ON TRIM(UPPER(p.marca)) = TRIM(UPPER(crp.marca)) AND p.id_empresa = crp.id_empresa
            WHERE p.id_empresa = %s
              AND p.numero_orden_origen = %s
              AND p.puerta_asignada IS NOT NULL
            ORDER BY
                IFNULL(crp.secuencia_picking, 9999) ASC,
                CASE
                    WHEN p.marca = 'NO EN BASE DE DATOS' THEN 99
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 1
                    WHEN p.codigo_producto = 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 2
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca = 'NO EN BASE DE DATOS' THEN 3
                    ELSE 4
                END ASC,
                p.estado_actividad ASC, p.descripcion_producto ASC
        """, (empresa_id, orden))
        data = cur.fetchall()
        return jsonify(data)
    except Exception as e:
        print(f"Error items verificador: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_verificador_bodegas.route('/api/verificador/confirmar_item', methods=['POST'])
@login_required_custom
@verificador_bodegas_required
def verificador_confirmar_item():
    d = request.get_json(silent=True) or {}
    id_row = d.get('id_row')
    verif_cajas = d.get('cajas_verificadas', 0)
    verif_unidades = d.get('unidades_verificadas', 0)
    usuario_id = session.get('usuario_id')
    empresa_id = session.get('empresa_id')

    if not id_row:
        return jsonify({'error': 'Datos incompletos'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # --- HEARTBEAT VERIFICADOR ---
            _registrar_heartbeat_verificador(cur, usuario_id, empresa_id)

            # Bloqueo Pesimista (FOR UPDATE) con validación Multi-Tenant (Leyes 1 y 5)
            cur.execute("""
                SELECT id, estado_actividad FROM picking_importacion_raw
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_row, empresa_id))
            row_item = cur.fetchone()
            if not row_item:
                mysql.connection.rollback()
                return jsonify({'error': 'Ítem no encontrado en su empresa.'}), 404

            estado_act = str(row_item.get('estado_actividad') or '').strip().upper()
            if estado_act not in ('ALISTADO', 'VERIFICADO'):
                mysql.connection.rollback()
                return jsonify({'error': 'El ítem aún no se encuentra en estado ALISTADO para verificación.'}), 400

            cur.execute("""
                UPDATE picking_importacion_raw
                SET
                    estado_actividad = 'VERIFICADO',
                    cajas_verificadas = %s,
                    unidades_verificadas = %s,
                    id_verificador = %s,
                    fecha_verificacion = NOW()
                WHERE id = %s AND id_empresa = %s
            """, (verif_cajas, verif_unidades, usuario_id, id_row, empresa_id))

            # REGISTRO DE AUDITORÍA BQA-ONE OBLIGATORIO (LEY 8)
            _registrar_auditoria_verificador(cur, 'CONFIRMAR_ITEM_VERIFICACION', d)
            mysql.connection.commit()
            return jsonify({'status': 'ok', 'message': 'Item verificado con éxito'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al confirmar ítem.'}), 500


# ==============================================================================
# DEVOLUCIÓN A RE-ALISTAMIENTO ANTE DISCREPANCIAS EN MUELLE
# ==============================================================================
@bp_verificador_bodegas.route('/api/verificador/rechazar_item', methods=['POST'])
@login_required_custom
@verificador_bodegas_required
def verificador_rechazar_item():
    d = request.get_json(silent=True) or {}
    id_row = d.get('id_row')
    verif_cajas = d.get('cajas_verificadas', 0)
    verif_unidades = d.get('unidades_verificadas', 0)
    usuario_id = session.get('usuario_id')
    empresa_id = session.get('empresa_id')

    if not id_row:
        return jsonify({'error': 'Datos incompletos para devolver el ítem.'}), 400

    try:
        cj_contadas = int(float(verif_cajas or 0))
        un_contadas = int(float(verif_unidades or 0))
    except (TypeError, ValueError):
        return jsonify({'error': 'Cantidades inválidas.'}), 400

    if cj_contadas < 0 or un_contadas < 0:
        return jsonify({'error': 'Las cantidades no pueden ser negativas.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # --- HEARTBEAT VERIFICADOR ---
            _registrar_heartbeat_verificador(cur, usuario_id, empresa_id)

            # Bloqueo Pesimista (FOR UPDATE) con aislamiento estricto por inquilino (Leyes 1 y 5)
            cur.execute("""
                SELECT id, numero_orden_origen, codigo_producto,
                       cajas_calculadas, unidades_calculadas,
                       cajas_alistadas, unidades_alistadas,
                       estado_actividad, novedad_alistamiento,
                       id_auxiliar_asignado, nombre_auxiliar_asignado
                FROM picking_importacion_raw
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_row, empresa_id))
            row = cur.fetchone()
            if not row:
                mysql.connection.rollback()
                return jsonify({'error': 'Ítem no encontrado en su empresa.'}), 404

            estado_actual = str(row.get('estado_actividad') or '').strip().upper()
            if estado_actual in ('DESPACHADO', 'TERMINADO'):
                mysql.connection.rollback()
                return jsonify({'error': 'No se puede devolver un ítem perteneciente a una orden ya despachada.'}), 400

            req_cj = int(float(row.get('cajas_calculadas') or 0))
            req_un = int(float(row.get('unidades_calculadas') or 0))

            # Conservar en muelle las unidades físicamente conformes para que el operador solo complete el faltante
            val_cj = max(0, min(req_cj, cj_contadas))
            val_un = max(0, min(req_un, un_contadas))
            if val_cj >= req_cj and val_un >= req_un:
                val_cj = 0
                val_un = 0

            cod_norm = str(row.get('codigo_producto') or '').strip().upper()
            nov_actual = str(row.get('novedad_alistamiento') or '').strip().upper()
            es_ciegas_previo = (
                nov_actual in ('AUTORIZADO_CIEGAS', 'DEVUELTO_CIEGAS')
                or cod_norm in ('', 'SIN_CODIGO')
            )
            novedad_devolucion = 'DEVUELTO_CIEGAS' if es_ciegas_previo else 'DEVUELTO_VERIFICACION'

            cur.execute("""
                UPDATE picking_importacion_raw
                SET estado_actividad = 'EN_PROCESO',
                    cajas_alistadas = %s,
                    unidades_alistadas = %s,
                    cajas_verificadas = %s,
                    unidades_verificadas = %s,
                    novedad_alistamiento = %s,
                    id_verificador = %s,
                    fecha_verificacion = NOW()
                WHERE id = %s AND id_empresa = %s
            """, (
                val_cj,
                val_un,
                val_cj,
                val_un,
                novedad_devolucion,
                usuario_id,
                id_row,
                empresa_id
            ))

            datos_audit = {
                'id_row': id_row,
                'numero_orden': row.get('numero_orden_origen'),
                'operario_responsable': row.get('nombre_auxiliar_asignado'),
                'cajas_reportadas_operador': row.get('cajas_alistadas'),
                'unidades_reportadas_operador': row.get('unidades_alistadas'),
                'cajas_validadas_muelle': val_cj,
                'unidades_validadas_muelle': val_un,
                'novedad_asignada': novedad_devolucion
            }
            _registrar_auditoria_verificador(cur, 'DEVOLVER_ITEM_A_OPERADOR', datos_audit)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': 'Ítem devuelto al operador para re-alistamiento inmediato.'
            })

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al devolver el ítem.'}), 500


# ==============================================================================
# ENDPOINT DE LATIDO (HEARTBEAT) PARA VISTA DE MENÚ
# ==============================================================================
@bp_verificador_bodegas.route('/api/verificador/ping', methods=['POST', 'GET'])
@login_required_custom
@verificador_bodegas_required
def verificador_ping():
    usuario_id = session.get('usuario_id')
    empresa_id = session.get('empresa_id')

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            _registrar_heartbeat_verificador(cur, usuario_id, empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'ok'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia en ping.'})


# ==============================================================================
# CIERRE Y SELLO DE AUDITORÍA DE LA ORDEN (BLOQUEO HASTA 100% VERIFICADO)
# ==============================================================================
@bp_verificador_bodegas.route('/api/verificador/sellar_orden', methods=['POST'])
@login_required_custom
@verificador_bodegas_required
def sellar_orden():
    d = request.get_json(silent=True) or {}
    orden = d.get('orden')
    firma_verificador = d.get('firma_verificador')
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')

    if not orden or not firma_verificador:
        return jsonify({'error': 'Datos incompletos para sellar la orden'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # --- HEARTBEAT VERIFICADOR ---
            _registrar_heartbeat_verificador(cur, usuario_id, empresa_id)

            # Bloqueo Pesimista sobre la totalidad de líneas de la orden para impedir sello parcial (Leyes 1 y 5)
            cur.execute("""
                SELECT id, estado_actividad
                FROM picking_importacion_raw
                WHERE numero_orden_origen = %s AND id_empresa = %s
                FOR UPDATE
            """, (orden, empresa_id))
            filas_orden = cur.fetchall()
            if not filas_orden:
                mysql.connection.rollback()
                return jsonify({'error': f'Orden #{orden} no encontrada en su empresa.'}), 404

            pendientes_total = [
                f for f in filas_orden
                if str(f.get('estado_actividad') or '').strip().upper() not in ('VERIFICADO', 'DESPACHADO', 'TERMINADO')
            ]
            if pendientes_total:
                mysql.connection.rollback()
                return jsonify({
                    'error': f'No se puede firmar ni sellar la orden #{orden}: aún faltan {len(pendientes_total)} ítem(s) por completar alistamiento o verificación.'
                }), 400

            # Bloqueo Pesimista (FOR UPDATE) sobre el acta de despacho con aislamiento Multi-Tenant
            cur.execute("""
                SELECT id FROM actas_despacho_flotacarga
                WHERE numero_orden = %s AND id_empresa = %s
                FOR UPDATE
            """, (orden, empresa_id))
            acta_existente = cur.fetchone()

            if acta_existente:
                cur.execute("""
                    UPDATE actas_despacho_flotacarga
                    SET firma_verificador = %s
                    WHERE numero_orden = %s AND id_empresa = %s
                """, (firma_verificador, orden, empresa_id))
            else:
                cur.execute("""
                    INSERT INTO actas_despacho_flotacarga (id_empresa, numero_orden, firma_verificador)
                    VALUES (%s, %s, %s)
                """, (empresa_id, orden, firma_verificador))

            # REGISTRO DE AUDITORÍA BQA-ONE OBLIGATORIO (LEY 8)
            _registrar_auditoria_verificador(cur, 'SELLAR_AUDITORIA_ORDEN', d)
            mysql.connection.commit()

            return jsonify({'status': 'ok', 'message': 'Auditoría sellada y firma guardada con éxito.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al sellar la orden.'}), 500


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_verificador_bodegas.after_request
def aplicar_cabeceras_anticache_verif_wms(response):
    """
    Garantiza cabeceras HTTP anti-caché en todas las lecturas JSON y vistas HTML
    de auditoría en tiempo real del Verificador de Bodegas WMS.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response