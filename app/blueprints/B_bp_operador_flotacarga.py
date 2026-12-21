# MÓDULO: TRANSPORTE_CARGA | SUBMÓDULO: OPERADOR_FLOTA | CONDICIÓN: OPCIONAL
# app/blueprints/B_bp_operador_flotacarga.py
import os
import math
import time
import json
import random
import string
import requests
from functools import wraps
from flask import Blueprint, render_template, session, redirect, url_for, request, jsonify, flash, current_app
from werkzeug.utils import secure_filename
from app import mysql
from app.utils import login_required_custom, validar_aptitud_operativa
from datetime import datetime, timedelta
import MySQLdb.cursors

bp_flotacarga = Blueprint('flotacarga', __name__)

def guardar_foto_odometro(base64_string, empresa_id, placa, sufijo):
    if not base64_string:
        return None
    try:
        import base64
        import time
        import os
        from flask import current_app
        
        base_dir = os.path.join(current_app.root_path, 'static', 'uploads', 'flotacarga', 'odometros', str(empresa_id), placa)
        os.makedirs(base_dir, exist_ok=True)
        
        header, encoded = base64_string.split(",", 1)
        data = base64.b64decode(encoded)
        filename = f"ODO_{sufijo}_{int(time.time())}.jpg"
        filepath = os.path.join(base_dir, filename)
        
        with open(filepath, "wb") as f:
            f.write(data)
            
        return f"uploads/flotacarga/odometros/{empresa_id}/{placa}/{filename}"
    except Exception as e:
        print(f"Error guardando foto odómetro: {e}")
        return None
    
GOOGLE_ROUTES_API_KEY = os.environ.get("GOOGLE_MAPS_API_KEY", "AIzaSyBloN0EeBxRj9CWnHZ9Wgjz721846DT4KY")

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

def consultar_distancia_google_routes(lat1, lng1, lat2, lng2):
    """
    Fallback híbrido: Consulta Google Routes API (Nivel Básico sin tráfico, $5/1000 req)
    únicamente cuando existe un corte de señal GPS > 1 km entre dos puntos consecutivos.
    Retorna la distancia vial en metros, o None si falla la red.
    """
    try:
        url = "https://routes.googleapis.com/directions/v2:computeRoutes"
        headers = {
            "Content-Type": "application/json",
            "X-Goog-Api-Key": GOOGLE_ROUTES_API_KEY,
            "X-Goog-FieldMask": "routes.distanceMeters"
        }
        payload = {
            "origin": {"location": {"latLng": {"latitude": float(lat1), "longitude": float(lng1)}}},
            "destination": {"location": {"latLng": {"latitude": float(lat2), "longitude": float(lng2)}}},
            "travelMode": "DRIVE",
            "routingPreference": "ROUTING_PREFERENCE_UNSPECIFIED",
            "computeAlternativeRoutes": False,
            "units": "METRIC"
        }
        resp = requests.post(url, headers=headers, json=payload, timeout=5)
        if resp.status_code == 200:
            data = resp.json()
            if data.get("routes") and len(data["routes"]) > 0:
                return float(data["routes"][0].get("distanceMeters", 0))
    except Exception as e:
        print(f"[ODOMETRO HIBRIDO] Error fallback Google Routes API: {e}")
    return None

def registrar_auditoria_operador(cur, accion, datos_dict):
    """
    Inserta registro estricto en registro_operaciones_bqa_one garantizando
    que cedula y usuario nunca sean NULL (sanea errores 500 en telemetría y operaciones).
    """
    emp = session.get('empresa') or 'Sistema'
    emp_id = session.get('empresa_id') or 0
    usr = session.get('nombre') or 'Sistema'
    ced = session.get('cedula')

    if not ced and session.get('usuario_id'):
        cur.execute("SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1", (session.get('usuario_id'), emp_id))
        row_usr = cur.fetchone()
        if row_usr:
            ced = row_usr['cedula'] if isinstance(row_usr, dict) else row_usr[0]
            if usr == 'Sistema':
                usr = (row_usr['nombre'] if isinstance(row_usr, dict) else row_usr[1]) or 'Sistema'

    ced = str(ced).strip() if ced else 'N/A'
    payload = {'accion': accion}
    if isinstance(datos_dict, dict):
        payload.update(datos_dict)
    else:
        payload['detalle'] = str(datos_dict)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one 
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        emp,
        emp_id,
        'B_bp_operador_flotacarga.py',
        'operador_flotacarga',
        json.dumps(payload, ensure_ascii=False),
        usr,
        ced
    ))

# ==============================================================================
# MIDDLEWARE DE JERARQUÍA Y PERMISOS
# ==============================================================================
def operador_flota_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('perfil', '')).strip().lower()
        if perfil not in ['operador_flotacarga', 'operador_flotaespecial']:
            if request.is_json:
                return jsonify(success=False, message="Acceso denegado: Perfil de Operador requerido."), 403
            flash('Acceso denegado: Se requiere perfil de Operador de Flota.', 'danger')
            return redirect(url_for('index'))
        return f(*args, **kwargs)
    return decorated_function

def cron_token_required(f):
    """
    Middleware de seguridad para endpoints automatizados (Cron Jobs).
    Exige la validación del token autorizado para prevenir ejecuciones expuestas (R-AUTH-001).
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if request.args.get('token') != 'BQA_CRON_2026':
            return jsonify({"status": "error", "message": "No autorizado"}), 403
        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# 1. RUTA: DASHBOARD PRINCIPAL DEL OPERADOR
# ==============================================================================
@bp_flotacarga.route('/dashboard_operador')
@login_required_custom
@operador_flota_required
def dashboard_operador():
    placa = session.get('placa_prelogueada')
    empresa_id = session.get('empresa_id')
    capacidad_vehiculo = 0
    requiere_km = True
    ultimo_km_preop = 0.0
    ultimo_km_global = 0.0
    captura_odometro_manual = True

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    captura_odometro_manual = obtener_captura_odometro_manual(cur, empresa_id)

    if placa:
        cur.execute("""
            SELECT COUNT(*) as total_aprobados, COALESCE(MAX(kilometraje_inicial), 0) as ultimo_km 
            FROM inspeccion_preoperacional 
            WHERE id_empresa = %s AND placa_vehiculo = %s 
            AND fecha_inspeccion = CURDATE() AND vehiculo_aprobado = 1
        """, (empresa_id, placa))
        preop = cur.fetchone()
        
        if not preop or int(preop.get('total_aprobados') or 0) == 0:
            cur.close()
            flash("Para iniciar operaciones, debe diligenciar y aprobar el preoperacional del día.", "warning")
            return redirect(url_for('preoperacional.preoperacional_tc'))
            
        ultimo_km_preop = float(preop['ultimo_km'] or 0.0)

        cur.execute("SELECT `capacidad (kg)`, COALESCE(odometro_virtual_km, 0) as odo_virtual FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1", (placa, empresa_id))
        v_data = cur.fetchone()
        if v_data:
            if v_data.get('capacidad (kg)'):
                capacidad_vehiculo = v_data.get('capacidad (kg)')
            odo_virtual = float(v_data.get('odo_virtual') or 0.0)
        else:
            odo_virtual = 0.0

        cur.execute("""
            SELECT COUNT(*) as viajes_hoy 
            FROM bitacora_viajes_flotacarga 
            WHERE id_empresa = %s AND placa = %s AND DATE(fecha_hora_inicio) = CURDATE() AND tipo_evento = 'INICIO_RUTA'
        """, (empresa_id, placa))
        viajes_hoy = cur.fetchone()['viajes_hoy']
        
        if viajes_hoy == 0 or not captura_odometro_manual:
            requiere_km = False

        if captura_odometro_manual:
            cur.execute("""
                SELECT MAX(km) as ultimo_km_global FROM (
                    SELECT MAX(kilometraje_evento) as km FROM bitacora_viajes_flotacarga WHERE placa = %s AND id_empresa = %s
                    UNION
                    SELECT MAX(kilometraje_inicial) as km FROM inspeccion_preoperacional WHERE placa_vehiculo = %s AND id_empresa = %s
                    UNION 
                    SELECT MAX(km_hora_tanqueo) as km FROM autorizaciones_tanqueo_flota WHERE placa = %s AND id_empresa = %s
                ) as sub
            """, (placa, empresa_id, placa, empresa_id, placa, empresa_id))
            row_global = cur.fetchone()
            ultimo_km_global = float(row_global['ultimo_km_global']) if row_global and row_global['ultimo_km_global'] else ultimo_km_preop
        else:
            ultimo_km_global = round(odo_virtual, 2)

    cur.close()

    return render_template(
        'B_modulo_operador_flotacarga.html',
        nit=session.get('nit'),
        empresa=session.get('empresa'),
        nombre=session.get('nombre'),
        capacidad_vehiculo=capacidad_vehiculo,
        requiere_km=requiere_km,
        ultimo_km=ultimo_km_global if (requiere_km or not captura_odometro_manual) else ultimo_km_preop,
        captura_odometro_manual=captura_odometro_manual
    )

# ==============================================================================
# 2. LÓGICA DE PRELOGIN Y VIAJES (Enlace con el Vehículo)
# ==============================================================================
@bp_flotacarga.route('/api/flota/prelogin', methods=['POST'])
@login_required_custom
@operador_flota_required
def prelogin_flota():
    import inspect

    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    nit_sesion = str(session.get('nit') or '').strip()

    datos = request.get_json(silent=True) or {}
    placa = str(datos.get('placa') or '').upper().strip()
    qr_nit = str(datos.get('nit') or '').strip()
    tipo_vehiculo_qr = str(datos.get('tipo') or '').strip()

    lat_raw = datos.get('lat')
    lng_raw = datos.get('lng')
    latitud = float(lat_raw) if lat_raw not in (None, '') else None
    longitud = float(lng_raw) if lng_raw not in (None, '') else None

    if not placa:
        return jsonify({"success": False, "message": "Placa de vehículo no proporcionada en el código QR."}), 400

    if qr_nit and qr_nit not in (nit_sesion, str(empresa_id)):
        return jsonify({"success": False, "message": "Acceso denegado: Este vehículo pertenece a otra empresa."}), 403

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            cur.execute("""
                SELECT id, placa, estatus, propiedad, tipo 
                FROM vehiculos 
                WHERE placa = %s AND id_empresa = %s 
                LIMIT 1 FOR UPDATE
            """, (placa, empresa_id))
            vehiculo = cur.fetchone()

            if not vehiculo:
                mysql.connection.rollback()
                cur.close()
                return jsonify({"success": False, "message": f"El vehículo con placa {placa} no está registrado en su empresa."}), 404

            cur.execute("""
                SELECT cedula, nombre 
                FROM usuarios 
                WHERE id = %s AND empresa_id = %s 
                LIMIT 1
            """, (usuario_id, empresa_id))
            usr_row = cur.fetchone()
            cedula_op = str((usr_row['cedula'] if usr_row and usr_row.get('cedula') else session.get('cedula')) or '').strip()

            if callable(validar_aptitud_operativa):
                sig = inspect.signature(validar_aptitud_operativa)
                mapa_params = {
                    'empresa_id': empresa_id,
                    'id_empresa': empresa_id,
                    'nit': nit_sesion,
                    'nit_empresa': nit_sesion,
                    'placa': placa,
                    'placa_vehiculo': placa,
                    'cedula': cedula_op,
                    'cedula_conductor': cedula_op,
                    'cedula_operador': cedula_op,
                    'documento': cedula_op,
                    'usuario_id': usuario_id,
                    'id_usuario': usuario_id,
                    'operador_id': usuario_id,
                    'id_operador': usuario_id,
                    'tipo_flota': 'carga',
                    'tipo_empresa': session.get('tipo_empresa', 'transporte_carga'),
                    'cur': cur,
                    'cursor': cur
                }
                kwargs_aptitud = {}
                args_faltantes = False
                for nombre_param, param_obj in sig.parameters.items():
                    if nombre_param in mapa_params:
                        kwargs_aptitud[nombre_param] = mapa_params[nombre_param]
                    elif param_obj.default is inspect.Parameter.empty and param_obj.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                        args_faltantes = True
                        break

                if not args_faltantes:
                    res_aptitud = validar_aptitud_operativa(**kwargs_aptitud)
                    if isinstance(res_aptitud, tuple) and len(res_aptitud) >= 2:
                        es_apto, msg_aptitud = bool(res_aptitud[0]), str(res_aptitud[1])
                    elif isinstance(res_aptitud, dict):
                        es_apto = bool(res_aptitud.get('apto', res_aptitud.get('success', True)))
                        msg_aptitud = str(res_aptitud.get('message', res_aptitud.get('mensaje', 'Bloqueo operativo PESV.')))
                    elif isinstance(res_aptitud, bool):
                        es_apto = res_aptitud
                        msg_aptitud = "Bloqueo PESV: Documentación vencida o faltante del vehículo o conductor."
                    else:
                        es_apto, msg_aptitud = True, ""

                    if not es_apto:
                        mysql.connection.rollback()
                        cur.close()
                        return jsonify({"success": False, "message": msg_aptitud}), 403

            cur.execute("""
                SELECT 1 
                FROM inspeccion_preoperacional 
                WHERE id_empresa = %s AND placa_vehiculo = %s 
                AND fecha_inspeccion = CURDATE() AND vehiculo_aprobado = 1 
                LIMIT 1
            """, (empresa_id, placa))
            inspeccion_hoy = cur.fetchone()

            nuevo_estatus = 'Logueado' if inspeccion_hoy else 'Prelogueado'

            cur.execute("""
                UPDATE vehiculos 
                SET estatus = %s 
                WHERE placa = %s AND id_empresa = %s
            """, (nuevo_estatus, placa, empresa_id))

            if inspeccion_hoy:
                cur.execute("""
                    UPDATE historial_sesiones_flota 
                    SET fecha_logout_manual = NOW(), estado_sesion = 'FINALIZADA'
                    WHERE id_usuario = %s AND id_empresa = %s AND estado_sesion = 'ACTIVA'
                """, (usuario_id, empresa_id))

                cur.execute("""
                    INSERT INTO historial_sesiones_flota 
                    (id_empresa, id_usuario, placa_vehiculo, fecha_login, latitud, longitud, estado_sesion)
                    VALUES (%s, %s, %s, NOW(), %s, %s, 'ACTIVA')
                """, (empresa_id, usuario_id, placa, latitud, longitud))
                redirect_url = "/router/flota"
            else:
                redirect_url = url_for('preoperacional.preoperacional_tc')

            registrar_auditoria_operador(cur, 'PRELOGIN_VEHICULO_FLOTA', {
                'placa': placa,
                'nuevo_estatus': nuevo_estatus,
                'inspeccion_aprobada_hoy': bool(inspeccion_hoy),
                'latitud': latitud,
                'longitud': longitud
            })

            mysql.connection.commit()
            cur.close()

            session.permanent = True
            session['placa_prelogueada'] = placa
            if tipo_vehiculo_qr:
                session['tipo_vehiculo_qr'] = tipo_vehiculo_qr

            return jsonify({
                "success": True,
                "message": "Vehículo verificado y enlazado correctamente.",
                "redirect_url": redirect_url
            }), 200

        except Exception as e:
            mysql.connection.rollback()
            cur.close()
            error_msg = str(e).lower()
            if "deadlock" in error_msg or "lock wait timeout" in error_msg:
                time.sleep(0.5)
                continue
            return jsonify({"success": False, "message": f"Error al procesar el prelogueo: {str(e)}"}), 500

    return jsonify({"success": False, "message": "Fricción de base de datos persistente al enlazar el vehículo."}), 500

@bp_flotacarga.route('/api/viaje/iniciar', methods=['POST'])
@login_required_custom
@operador_flota_required
def iniciar_viaje():
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    placa = session.get('placa_prelogueada')

    if not placa:
        return jsonify({"status": "error", "message": "No hay vehículo prelogueado."}), 400

    datos = request.get_json(silent=True) or {}
    peso_estimado = datos.get('peso_estimado')
    foto_odometro_base64 = datos.get('foto_odometro_base64')

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        captura_odometro_manual = obtener_captura_odometro_manual(cur, empresa_id)

        if captura_odometro_manual:
            kilometraje_inicial = datos.get('kilometraje_inicial')
            if not kilometraje_inicial:
                cur.close()
                return jsonify({"status": "error", "message": "El kilometraje inicial es obligatorio."}), 400
            kilometraje_inicial = float(kilometraje_inicial)
        else:
            cur.execute("SELECT COALESCE(odometro_virtual_km, 0) as odo_virtual FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1", (placa, empresa_id))
            row_odo = cur.fetchone()
            kilometraje_inicial = round(float(row_odo['odo_virtual']), 2) if row_odo and row_odo.get('odo_virtual') is not None else 0.0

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
            if captura_odometro_manual and kilometraje_inicial < ultimo_km:
                cur.close()
                return jsonify({"status": "error", "message": f"Inconsistencia: El kilometraje ingresado ({kilometraje_inicial}) es menor al último registrado en el sistema ({ultimo_km})."}), 400
            kilometraje_recorrido = max(0.0, kilometraje_inicial - ultimo_km)

        nuevo_acumulado = ultimo_acumulado + kilometraje_recorrido

        cur.execute("""
            SELECT COUNT(DISTINCT consecutivo_viaje) as total 
            FROM bitacora_viajes_flotacarga 
            WHERE id_empresa = %s AND placa = %s AND YEAR(fecha_hora_inicio) = YEAR(NOW())
            FOR UPDATE
        """, (empresa_id, placa))
        resultado = cur.fetchone()
        contador = (resultado['total'] if resultado else 0) + 1
        
        consecutivo = f"VIAJE-{placa}-{str(contador).zfill(3)}"

        ruta_foto = guardar_foto_odometro(foto_odometro_base64, empresa_id, placa, 'INICIO') if foto_odometro_base64 else None

        cur.execute("""
            INSERT INTO bitacora_viajes_flotacarga 
            (id_empresa, placa, id_usuario, consecutivo_viaje, tipo_evento, kilometraje_evento, kilometraje_acumulado, peso_evento, ruta_evidencia, fecha_hora_inicio, descripcion)
            VALUES (%s, %s, %s, %s, 'INICIO_RUTA', %s, %s, %s, %s, NOW(), 'Inicio de ruta y rastreo')
        """, (empresa_id, placa, usuario_id, consecutivo, kilometraje_inicial, nuevo_acumulado, peso_estimado, ruta_foto))

        payload_auditoria = {
            'accion': 'INICIAR_RUTA',
            'placa': placa,
            'consecutivo': consecutivo,
            'kilometraje_inicial': kilometraje_inicial,
            'ultimo_kilometraje': ultimo_km,
            'kilometraje_acumulado_delta': kilometraje_recorrido,
            'nuevo_kilometraje_acumulado': nuevo_acumulado,
            'peso_estimado': peso_estimado
        }
        registrar_auditoria_operador(cur, 'INICIAR_RUTA', payload_auditoria)

        mysql.connection.commit()

        session.permanent = True
        session['viaje_activo'] = True
        session['consecutivo_viaje'] = consecutivo

        return jsonify({"status": "success", "consecutivo": consecutivo}), 200
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        cur.close()

@bp_flotacarga.route('/api/viaje/finalizar', methods=['POST'])
@login_required_custom
@operador_flota_required
def finalizar_viaje():
    consecutivo = session.get('consecutivo_viaje')
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    placa = session.get('placa_prelogueada')
    
    if not consecutivo:
        return jsonify({"status": "error", "message": "No hay un viaje activo para finalizar."}), 400

    cur = mysql.connection.cursor()
    try:
        # Cierre del viaje en la bitácora
        cur.execute("""
            INSERT INTO bitacora_viajes_flotacarga 
            (id_empresa, placa, id_usuario, consecutivo_viaje, tipo_evento, fecha_hora_inicio, descripcion)
            VALUES (%s, %s, %s, %s, 'FIN_RUTA', NOW(), 'Finalización de ruta y rastreo')
        """, (empresa_id, placa, usuario_id, consecutivo))
        
        # Auditoría BQA-ONE
        payload_auditoria = {'accion': 'FINALIZAR_RUTA', 'placa': placa, 'consecutivo': consecutivo}
        cur.execute("""
            INSERT INTO registro_operaciones_bqa_one 
            (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            session.get('empresa', 'Sistema'), empresa_id, 'B_bp_operador_flotacarga.py', 'operador_flotacarga',
            json.dumps(payload_auditoria, ensure_ascii=False), session.get('nombre', 'Sistema'), session.get('cedula', 'N/A')
        ))

        mysql.connection.commit()

        session.pop('viaje_activo', None)
        session.pop('consecutivo_viaje', None)
        session.pop('id_viaje', None) # Limpieza de variable heredada

        return jsonify({"status": "success"}), 200
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        cur.close()

@bp_flotacarga.route('/api/viaje/recuperar', methods=['POST'])
@login_required_custom
@operador_flota_required
def recuperar_viaje():
    datos = request.get_json(silent=True) or {}
    placa = datos.get('placa')
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    
    if not placa:
        return jsonify({"status": "error", "message": "Placa no proporcionada"}), 400

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        # Busca un INICIO_RUTA que NO tenga un evento de FIN_RUTA asociado en la bitácora
        cur.execute("""
            SELECT consecutivo_viaje 
            FROM bitacora_viajes_flotacarga 
            WHERE placa = %s AND id_empresa = %s AND id_usuario = %s AND tipo_evento = 'INICIO_RUTA'
            AND consecutivo_viaje NOT IN (
                SELECT consecutivo_viaje FROM bitacora_viajes_flotacarga 
                WHERE placa = %s AND id_empresa = %s AND tipo_evento = 'FIN_RUTA'
            )
            ORDER BY id DESC LIMIT 1
        """, (placa, empresa_id, usuario_id, placa, empresa_id))
        viaje = cur.fetchone()

        if viaje:
            session.permanent = True
            session['placa_prelogueada'] = placa
            session['viaje_activo'] = True
            session['consecutivo_viaje'] = viaje['consecutivo_viaje']

            cur.execute("UPDATE vehiculos SET estatus = 'Logueado' WHERE placa = %s AND id_empresa = %s", (placa, empresa_id))
            
            cur.execute("""
                INSERT INTO historial_sesiones_flota (id_empresa, id_usuario, placa_vehiculo, fecha_login, estado_sesion)
                VALUES (%s, %s, %s, NOW(), 'ACTIVA')
            """, (empresa_id, usuario_id, placa))

            mysql.connection.commit()
            return jsonify({"status": "success", "consecutivo": viaje['consecutivo_viaje']}), 200
        else:
            return jsonify({"status": "error", "message": "No se encontró un viaje activo válido para recuperar."}), 404
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        cur.close()
# ==============================================================================
# 3. RUTAS DE SESIÓN EN VIVO Y HEARTBEAT CON MANEJO DE DEADLOCKS (BACKOFF)
# ==============================================================================
@bp_flotacarga.route('/api/flota/heartbeat', methods=['POST'])
@login_required_custom
def heartbeat_flota():
    if 'usuario_id' not in session:
        return jsonify({"status": "error", "message": "No autenticado"}), 401
        
    usuario_id = session.get('usuario_id')
    
    for intento in range(3):
        try:
            cur = mysql.connection.cursor()
            cur.execute("""
                INSERT INTO monitoreo_actividad (id_usuario, ultima_actividad)
                VALUES (%s, NOW())
                ON DUPLICATE KEY UPDATE ultima_actividad = NOW()
            """, (usuario_id,))
            mysql.connection.commit()
            cur.close()
            return jsonify({"status": "success"})
        except Exception as e:
            mysql.connection.rollback()
            error_msg = str(e).lower()
            if "deadlock" in error_msg or "lock wait timeout" in error_msg:
                time.sleep(0.5)
                continue
            return jsonify({"status": "error", "message": str(e)}), 500
            
    return jsonify({"status": "error", "message": "Fricción de base de datos persistente."}), 500

@bp_flotacarga.route('/api/flota/logout_manual', methods=['POST'])
@login_required_custom
def logout_manual_flota():
    if 'usuario_id' not in session: 
        return jsonify({"status": "error"}), 401
    
    if session.get('viaje_activo'):
        return jsonify({"status": "error", "message": "No puedes cerrar sesión mientras el viaje está en curso. Finaliza el viaje primero."}), 403
        
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    placa = session.get('placa_prelogueada')
    
    try:
        cur = mysql.connection.cursor()
        cur.execute("""
            UPDATE historial_sesiones_flota 
            SET fecha_logout_manual = NOW(), estado_sesion = 'FINALIZADA'
            WHERE id_usuario = %s AND id_empresa = %s AND estado_sesion = 'ACTIVA'
            ORDER BY id DESC LIMIT 1
        """, (usuario_id, empresa_id))
        
        if placa:
            cur.execute("UPDATE vehiculos SET estatus = 'No logueado' WHERE placa = %s AND id_empresa = %s", (placa, empresa_id))
            
        mysql.connection.commit()
        cur.close()
        
        session.pop('placa_prelogueada', None)
        return jsonify({"status": "success"})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

# ==============================================================================
# 4. MOTOR DE RASTREO, GEOCERCA Y RUTAS HISTÓRICAS (MIGRADO A BITÁCORA)
# ==============================================================================
@bp_flotacarga.route('/api/actualizar_ubicacion', methods=['POST'])
@login_required_custom
def actualizar_ubicacion():
    if 'usuario_id' not in session or 'placa_prelogueada' not in session:
        return jsonify({"status": "error", "message": "Sesión inválida o vehículo no logueado"}), 401

    placa = session.get('placa_prelogueada')
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    consecutivo = session.get('consecutivo_viaje', 'SIN-RUTA')
    datos = request.get_json(silent=True) or {}
    
    ubicaciones = datos.get('ubicaciones', [])
    if not ubicaciones:
        latitud = datos.get('lat')
        longitud = datos.get('lng')
        if latitud and longitud:
            ubicaciones = [{'lat': latitud, 'lng': longitud, 'fecha_hora': datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]

    if not ubicaciones:
        return jsonify({"status": "error", "message": "Faltan coordenadas"}), 400

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            # Bloqueo pesimista sobre el vehículo para acumular el odómetro virtual de forma atómica
            cur.execute("""
                SELECT ultima_latitud, ultima_longitud, COALESCE(odometro_virtual_km, 0) as odometro_virtual_km 
                FROM vehiculos 
                WHERE placa = %s AND id_empresa = %s 
                FOR UPDATE
            """, (placa, empresa_id))
            veh = cur.fetchone()

            lat_prev = float(veh['ultima_latitud']) if veh and veh.get('ultima_latitud') is not None else None
            lng_prev = float(veh['ultima_longitud']) if veh and veh.get('ultima_longitud') is not None else None
            odo_virtual = float(veh['odometro_virtual_km']) if veh and veh.get('odometro_virtual_km') is not None else 0.0

            distancia_lote_metros = 0.0
            fallbacks_google = 0

            for ubi in ubicaciones:
                lat_act = float(ubi['lat'])
                lng_act = float(ubi['lng'])
                fecha_hora = ubi.get('fecha_hora', datetime.now().strftime('%Y-%m-%d %H:%M:%S'))

                cur.execute("""
                    SELECT id FROM bitacora_viajes_flotacarga 
                    WHERE id_empresa = %s AND placa = %s AND fecha_hora_inicio = %s AND tipo_evento = 'TELEMETRIA'
                    LIMIT 1
                """, (empresa_id, placa, fecha_hora))
                
                if not cur.fetchone():
                    cur.execute("""
                        INSERT INTO bitacora_viajes_flotacarga 
                        (id_empresa, placa, id_usuario, consecutivo_viaje, tipo_evento, subtipo_evento, latitud, longitud, fecha_hora_inicio)
                        VALUES (%s, %s, %s, %s, 'TELEMETRIA', 'Automático', %s, %s, %s)
                    """, (empresa_id, placa, usuario_id, consecutivo, lat_act, lng_act, fecha_hora))

                    # Cálculo Híbrido de Distancia (Haversine + Fallback Google Routes > 1 km)
                    if lat_prev is not None and lng_prev is not None:
                        dist_m = calcular_distancia(lat_prev, lng_prev, lat_act, lng_act)
                        # Descartar ruido estacionario (< 5 m) y teletransportación GPS extrema (> 80 km en un solo salto)
                        if 5.0 <= dist_m <= 80000.0:
                            if dist_m > 1000.0:
                                dist_google = consultar_distancia_google_routes(lat_prev, lng_prev, lat_act, lng_act)
                                if dist_google is not None and dist_google > 0:
                                    distancia_lote_metros += dist_google
                                    fallbacks_google += 1
                                else:
                                    distancia_lote_metros += dist_m
                            else:
                                distancia_lote_metros += dist_m

                    lat_prev = lat_act
                    lng_prev = lng_act

            nuevo_odo_virtual = round(odo_virtual + (distancia_lote_metros / 1000.0), 2)
            ultima_lat = ubicaciones[-1]['lat']
            ultima_lng = ubicaciones[-1]['lng']

            cur.execute("""
                UPDATE vehiculos 
                SET ultima_latitud = %s, ultima_longitud = %s, odometro_virtual_km = %s 
                WHERE placa = %s AND id_empresa = %s
            """, (ultima_lat, ultima_lng, nuevo_odo_virtual, placa, empresa_id))

            registrar_auditoria_operador(cur, 'REGISTRO_TELEMETRIA', {
                'placa': placa,
                'consecutivo': consecutivo,
                'puntos_trazados': len(ubicaciones),
                'distancia_sumada_km': round(distancia_lote_metros / 1000.0, 3),
                'odometro_virtual_km': nuevo_odo_virtual,
                'fallbacks_google': fallbacks_google
            })

            mysql.connection.commit()
            cur.close()
            return jsonify({"status": "success", "odometro_virtual_km": nuevo_odo_virtual}), 200
            
        except Exception as e:
            mysql.connection.rollback()
            cur.close()
            error_msg = str(e).lower()
            if "deadlock" in error_msg or "lock wait timeout" in error_msg:
                time.sleep(0.5)
                continue
            return jsonify({"status": "error", "message": str(e)}), 500

    return jsonify({"status": "error", "message": "Deadlock persistente en actualización GPS"}), 500

@bp_flotacarga.route('/api/registrar_parada', methods=['POST'])
@login_required_custom
def registrar_parada():
    if 'usuario_id' not in session or 'placa_prelogueada' not in session:
        return jsonify({"status": "error", "message": "Sesión inválida"}), 401
        
    datos = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    placa = session.get('placa_prelogueada')
    usuario_id = session.get('usuario_id')
    consecutivo = session.get('consecutivo_viaje', 'SIN-RUTA')
    
    paradas = datos.get('paradas', [])
    if not paradas and 'lat' in datos:
        paradas = [datos]
        
    if not paradas:
        return jsonify({"status": "error", "message": "Datos de parada vacíos"}), 400
        
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        ids_insertados = []
        for p in paradas:
            fecha_p = p.get('fecha', datetime.now().strftime('%Y-%m-%d'))
            hora_p = p.get('hora_inicio', datetime.now().strftime('%H:%M:%S'))
            fecha_hora_completa = f"{fecha_p} {hora_p}"
            
            cur.execute("""
                SELECT id FROM bitacora_viajes_flotacarga 
                WHERE id_empresa = %s AND placa = %s AND fecha_hora_inicio = %s AND tipo_evento = 'PARADA'
                LIMIT 1
            """, (empresa_id, placa, fecha_hora_completa))
            
            existente = cur.fetchone()
            
            if existente:
                ids_insertados.append({"temp_id": p.get('temp_id'), "db_id": existente['id']})
            else:
                cur.execute("""
                    INSERT INTO bitacora_viajes_flotacarga 
                    (id_empresa, placa, id_usuario, consecutivo_viaje, tipo_evento, subtipo_evento, latitud, longitud, direccion_google, descripcion, fecha_hora_inicio)
                    VALUES (%s, %s, %s, %s, 'PARADA', %s, %s, %s, %s, %s, %s)
                """, (
                    empresa_id, placa, usuario_id, consecutivo, 
                    p.get('origen_registro', 'Manual'),
                    p.get('lat'), p.get('lng'),
                    p.get('nombre_punto', 'Ubicación Desconocida'),
                    p.get('tipo_actividad', 'Otra'),
                    fecha_hora_completa
                ))
                nuevo_id = cur.lastrowid
                ids_insertados.append({"temp_id": p.get('temp_id'), "db_id": nuevo_id})

        registrar_auditoria_operador(cur, 'REGISTRAR_PARADA_BITACORA', {
            'placa': placa,
            'consecutivo': consecutivo
        })

        mysql.connection.commit()
        return jsonify({"status": "success", "ids_mapeados": ids_insertados}), 200
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        cur.close()

@bp_flotacarga.route('/api/actualizar_fin_parada', methods=['POST'])
@login_required_custom
def actualizar_fin_parada():
    if 'usuario_id' not in session: 
        return jsonify({"status": "error"}), 401
    
    datos = request.get_json(silent=True) or {}
    paradas = datos.get('paradas', [])
    if not paradas and 'id' in datos:
        paradas = [datos]
        
    cur = mysql.connection.cursor()
    try:
        for p in paradas:
            if p.get('id'):
                # Actualiza la hora de fin concatenando la fecha del inicio del evento de la bitácora
                cur.execute("""
                    UPDATE bitacora_viajes_flotacarga 
                    SET fecha_hora_fin = CONCAT(DATE(fecha_hora_inicio), ' ', %s)
                    WHERE id = %s AND id_empresa = %s AND tipo_evento = 'PARADA'
                """, (p.get('hora_fin', datetime.now().strftime('%H:%M:%S')), p.get('id'), session.get('empresa_id')))
        
        payload_auditoria = {'accion': 'FINALIZAR_PARADA_BITACORA'}
        cur.execute("""
            INSERT INTO registro_operaciones_bqa_one 
            (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            session.get('empresa', 'Sistema'), session.get('empresa_id'), 'B_bp_operador_flotacarga.py', 'operador_flotacarga',
            json.dumps(payload_auditoria, ensure_ascii=False), session.get('nombre', 'Sistema'), session.get('cedula', 'N/A')
        ))

        mysql.connection.commit()
        return jsonify({"status":"success"})
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status":"error", "message": str(e)}), 500
    finally:
        cur.close()

def calcular_distancia(lat1, lon1, lat2, lon2):
    R = 6371000 
    phi1 = math.radians(float(lat1))
    phi2 = math.radians(float(lat2))
    delta_phi = math.radians(float(lat2) - float(lat1))
    delta_lambda = math.radians(float(lon2) - float(lon1))
    a = math.sin(delta_phi/2.0)**2 + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda/2.0)**2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
    return R * c

@bp_flotacarga.route('/cron/deslogueo_geocerca', methods=['GET'])
@cron_token_required
def cron_deslogueo_geocerca():
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("""
            SELECT v.placa, v.id_empresa, v.ultima_latitud, v.ultima_longitud, 
                   e.nombre_comercial, e.base_latitud, e.base_longitud, e.radio_permitido_metros
            FROM vehiculos v
            JOIN empresas e ON CAST(v.id_empresa AS CHAR) = e.nit
            WHERE v.estatus IN ('Logueado', 'Prelogueado') 
              AND v.ultima_latitud IS NOT NULL AND e.base_latitud IS NOT NULL
        """)
        vehiculos = cur.fetchall()
        deslogueos = {}
        nombres_empresas = {}
        total_deslogueados = 0
        
        for v in vehiculos:
            distancia = calcular_distancia(
                v['ultima_latitud'], v['ultima_longitud'],
                v['base_latitud'], v['base_longitud']
            )
            if distancia <= (v['radio_permitido_metros'] or 200):
                emp_id = v['id_empresa']
                deslogueos.setdefault(emp_id, []).append(v['placa'])
                nombres_empresas[emp_id] = v.get('nombre_comercial') or 'Sistema'
                total_deslogueados += 1
                
        for emp_id, placas in deslogueos.items():
            format_strings = ','.join(['%s'] * len(placas))
            params = tuple(placas) + (emp_id,)
            cur.execute(
                f"UPDATE vehiculos SET estatus = 'No logueado' WHERE placa IN ({format_strings}) AND id_empresa = %s",
                params
            )
            payload_auditoria = {
                'accion': 'CRON_DESLOGUEO_GEOCERCA',
                'placas_deslogueadas': placas,
                'cantidad': len(placas)
            }
            cur.execute("""
                INSERT INTO registro_operaciones_bqa_one 
                (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                nombres_empresas.get(emp_id, 'Sistema'),
                emp_id,
                'B_bp_operador_flotacarga.py',
                'operador_flotacarga',
                json.dumps(payload_auditoria, ensure_ascii=False),
                'SISTEMA_CRON',
                'CRON'
            ))
            
        mysql.connection.commit()
        return jsonify({"status": "success", "total_deslogueados": total_deslogueados}), 200
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        cur.close()

# ==============================================================================
# 5. REGISTRO DE NOVEDADES EN RUTA (MIGRADO A BITÁCORA)
# ==============================================================================
@bp_flotacarga.route('/api/flota/registrar_novedad', methods=['POST'])
@login_required_custom
@operador_flota_required
def registrar_novedad():
    if 'usuario_id' not in session or 'placa_prelogueada' not in session:
        return jsonify({"status": "error", "message": "Sesión inválida o vehículo no logueado"}), 401

    empresa_id = session.get('empresa_id')
    placa = session.get('placa_prelogueada')
    usuario_id = session.get('usuario_id')
    consecutivo = session.get('consecutivo_viaje', 'SIN-RUTA')
    
    tipo_novedad = request.form.get('tipo_novedad', 'Incidente Vial')
    descripcion = request.form.get('descripcion', '')
    latitud = request.form.get('lat', '')
    longitud = request.form.get('lng', '')
    direccion_google = request.form.get('direccion_google', 'Ubicación Desconocida')
    
    # Nuevos campos de Mantenimiento y Auditoría de Odómetro en Novedades
    km_falla = request.form.get('km_falla', None)
    sistema_afectado = request.form.get('sistema_afectado', None)

    cur_flag = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    captura_odometro_manual = obtener_captura_odometro_manual(cur_flag, empresa_id)
    if not captura_odometro_manual and tipo_novedad in ['Varada', 'Incidente Vial']:
        cur_flag.execute("SELECT COALESCE(odometro_virtual_km, 0) as odo_virtual FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1", (placa, empresa_id))
        row_odo = cur_flag.fetchone()
        km_falla = round(float(row_odo['odo_virtual']), 2) if row_odo and row_odo.get('odo_virtual') is not None else 0.0
    cur_flag.close()
    
    if tipo_novedad in ['Varada', 'Incidente Vial']:
        if not sistema_afectado or (captura_odometro_manual and not km_falla):
            return jsonify({"status": "error", "message": "Kilometraje y Sistema Afectado son obligatorios para este tipo de novedad."}), 400
        
    if km_falla is not None and str(km_falla).strip() != '':
        try:
            km_falla = float(km_falla)
        except ValueError:
            return jsonify({"status": "error", "message": "El kilometraje debe ser un número válido."}), 400
    else:
        km_falla = None

    # Interceptar el sistema afectado dentro de la descripción para lectura transparente en el Tablero Mantenimiento
    if sistema_afectado:
        descripcion = f"[SISTEMA AFECTADO: {sistema_afectado}] {descripcion}"

    archivo_foto = request.files.get('foto')
    ruta_foto = None
    
    if archivo_foto and archivo_foto.filename:
        base_dir = os.path.join(current_app.root_path, 'static', 'uploads', 'flotacarga', 'novedades', str(empresa_id), placa)
        os.makedirs(base_dir, exist_ok=True)
        
        filename = secure_filename(archivo_foto.filename)
        timestamp = int(time.time())
        ext = filename.rsplit('.', 1)[-1].lower() if '.' in filename else 'jpg'
        nuevo_nombre = f"NOVEDAD_{timestamp}.{ext}"
        ruta_fisica = os.path.join(base_dir, nuevo_nombre)
        ruta_bd = f"uploads/flotacarga/novedades/{empresa_id}/{placa}/{nuevo_nombre}"
        
        try:
            archivo_foto.save(ruta_fisica)
            ruta_foto = ruta_bd
        except Exception as e:
            print(f"Error guardando foto de novedad: {e}")

    cur = mysql.connection.cursor()
    try:
        # Se guarda el km_falla en la columna nativa de kilometraje_evento de la bitácora
        cur.execute("""
            INSERT INTO bitacora_viajes_flotacarga 
            (id_empresa, placa, id_usuario, consecutivo_viaje, tipo_evento, subtipo_evento, latitud, longitud, direccion_google, descripcion, ruta_evidencia, fecha_hora_inicio, kilometraje_evento)
            VALUES (%s, %s, %s, %s, 'NOVEDAD', %s, %s, %s, %s, %s, %s, NOW(), %s)
        """, (empresa_id, placa, usuario_id, consecutivo, tipo_novedad, latitud if latitud else None, longitud if longitud else None, direccion_google, descripcion, ruta_foto, km_falla))
        
        payload_auditoria = {
            'accion': 'REGISTRAR_NOVEDAD_BITACORA', 
            'placa': placa, 
            'consecutivo': consecutivo, 
            'novedad': tipo_novedad,
            'km_falla': km_falla,
            'sistema_afectado': sistema_afectado
        }
        cur.execute("""
            INSERT INTO registro_operaciones_bqa_one 
            (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (
            session.get('empresa', 'Sistema'), empresa_id, 'B_bp_operador_flotacarga.py', 'operador_flotacarga',
            json.dumps(payload_auditoria, ensure_ascii=False), session.get('nombre', 'Sistema'), session.get('cedula', 'N/A')
        ))

        mysql.connection.commit()
        return jsonify({"status": "success", "message": "Novedad registrada exitosamente"}), 200
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        cur.close()
        
@bp_flotacarga.route('/api/flota/solicitar_autorizacion_tanqueo', methods=['POST'])
@login_required_custom
@operador_flota_required
def solicitar_autorizacion_tanqueo():
    if 'usuario_id' not in session or 'placa_prelogueada' not in session:
        return jsonify({"status": "error", "message": "Sesión inválida o vehículo no logueado"}), 401

    empresa_id = session.get('empresa_id')
    empresa_nombre = session.get('empresa') or 'Sistema'
    placa = session.get('placa_prelogueada')
    usuario_id = session.get('usuario_id')
    consecutivo = session.get('consecutivo_viaje', 'SIN-RUTA')

    datos = request.get_json(silent=True) or {}
    origen_lat = datos.get('origen_lat')
    origen_lng = datos.get('origen_lng')
    tipo_viaje = str(datos.get('tipo_viaje', 'Urbano')).strip()
    km_hora_tanqueo_raw = datos.get('km_hora_tanqueo')

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            captura_odometro_manual = obtener_captura_odometro_manual(cur, empresa_id)

            if captura_odometro_manual:
                if km_hora_tanqueo_raw is None or float(km_hora_tanqueo_raw) <= 0:
                    cur.close()
                    return jsonify({"status": "error", "message": "El kilometraje actual del odómetro es obligatorio."}), 400
                km_hora_tanqueo = float(km_hora_tanqueo_raw)
            else:
                cur.execute("SELECT COALESCE(odometro_virtual_km, 0) as odo_virtual FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1", (placa, empresa_id))
                row_odo = cur.fetchone()
                km_hora_tanqueo = round(float(row_odo['odo_virtual']), 2) if row_odo and row_odo.get('odo_virtual') is not None else 0.0

            # --- VALIDACIÓN ANTI-RETROCESO Y CÁLCULO DELTA DE KILOMETRAJE ---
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
            
            kilometraje_recorrido = 0.0
            if ultimo_km is not None:
                if captura_odometro_manual and km_hora_tanqueo < ultimo_km:
                    mysql.connection.rollback()
                    cur.close()
                    return jsonify({"status": "error", "message": f"Inconsistencia: El kilometraje de tanqueo ({km_hora_tanqueo}) es menor al último registrado en el sistema ({ultimo_km})."}), 400
                kilometraje_recorrido = max(0.0, km_hora_tanqueo - ultimo_km)
            # --------------------------------------------------------------

            # 1. Bloqueo pesimista sobre vehículo para leer límites de rendimiento (km/gal)
            cur.execute("""
                SELECT limite_minimo_rend_combustible, limite_maximo_rend_combustible 
                FROM vehiculos 
                WHERE placa = %s AND id_empresa = %s 
                LIMIT 1 FOR UPDATE
            """, (placa, empresa_id))
            vh = cur.fetchone()

            if not vh or vh.get('limite_minimo_rend_combustible') is None or vh.get('limite_maximo_rend_combustible') is None:
                mysql.connection.rollback()
                cur.close()
                return jsonify({"status": "error", "message": "El vehículo no tiene configurados los límites mínimo y máximo de rendimiento (km/gal)."}), 400

            lim_min = float(vh['limite_minimo_rend_combustible'])
            lim_max = float(vh['limite_maximo_rend_combustible'])
            media_rendimiento = (lim_min + lim_max) / 2.0

            if media_rendimiento <= 0:
                mysql.connection.rollback()
                cur.close()
                return jsonify({"status": "error", "message": "El rendimiento medio del vehículo debe ser mayor a cero."}), 400

            distancia_estimada = 0.0
            destino_texto = ""

            # 2. Dos métodos de cálculo según tipo de viaje
            if tipo_viaje == 'Urbano':
                # Hora actual en Colombia (UTC-5) al momento de la solicitud
                now_local = datetime.now()
                now_utc = datetime.utcnow()
                server_offset = round((now_local - now_utc).total_seconds() / 3600)
                adj_hours = -5 - server_offset
                ahora_col = now_local + timedelta(hours=adj_hours)

                hora_decimal = ahora_col.hour + (ahora_col.minute / 60.0)
                # Cálculo de horas restantes de la jornada estándar de 8 horas (inicio base 08:00 AM)
                horas_transcurridas_solicitud = max(0.0, hora_decimal - 8.0)
                horas_restantes = max(0.0, 8.0 - horas_transcurridas_solicitud)

                if horas_restantes <= 0:
                    mysql.connection.rollback()
                    cur.close()
                    return jsonify({
                        "status": "error",
                        "message": f"La hora actual de solicitud ({ahora_col.strftime('%H:%M')}) supera el turno estándar de 8 horas (0 horas restantes)."
                    }), 400

                # Velocidad fija de 40 km/h * horas restantes
                distancia_estimada = round(horas_restantes * 40.0, 2)
                destino_texto = f"Viaje Urbano (Hora solicitud: {ahora_col.strftime('%H:%M')})"

            elif tipo_viaje == 'Entre Ciudades':
                distancia_estimada = round(float(datos.get('distancia_km', 0)), 2)
                destino_texto = str(datos.get('destino_texto', '')).strip()
                if distancia_estimada <= 0 or not destino_texto:
                    mysql.connection.rollback()
                    cur.close()
                    return jsonify({"status": "error", "message": "Debe seleccionar un destino válido en Google Maps para determinar la distancia."}), 400
            else:
                mysql.connection.rollback()
                cur.close()
                return jsonify({"status": "error", "message": "Tipo de viaje no válido."}), 400

            # 3. Galones aprobados = Distancia (km) / Valor medio rendimiento (km/gal)
            galones_aprobados = round(distancia_estimada / media_rendimiento, 2)

            # 4. Código único de aprobación de 6 caracteres
            codigo_autorizacion = ''.join(random.choices(string.ascii_uppercase + string.digits, k=6))

            # 5. Consultar datos del operador logueado que validó el QR
            cur.execute("SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1", (usuario_id, empresa_id))
            usr_row = cur.fetchone()
            cedula_op = (usr_row['cedula'] if usr_row and usr_row.get('cedula') else session.get('cedula')) or 'N/A'
            nombre_operador = (usr_row['nombre'] if usr_row and usr_row.get('nombre') else session.get('nombre')) or 'Operador'

            cur.execute("""
                SELECT nombre, telefono, telegram_chat_id 
                FROM conductores_carga 
                WHERE cedula = %s AND id_empresa = %s 
                LIMIT 1
            """, (cedula_op, empresa_id))
            conductor = cur.fetchone()

            if conductor and conductor.get('nombre'):
                nombre_operador = conductor['nombre']
            telefono_operador = conductor['telefono'] if conductor and conductor.get('telefono') else 'No registrado'
            chat_id_conductor = conductor['telegram_chat_id'] if conductor and conductor.get('telegram_chat_id') else None

            # 6. Registrar en la tabla autorizaciones_tanqueo_flota inyectando el kilometraje_recorrido
            cur.execute("""
                INSERT INTO autorizaciones_tanqueo_flota 
                (fecha_hora, empresa, id_empresa, placa, operador, id_operador, tipo_viaje, km_hora_tanqueo, kilometraje_recorrido, galones_aprobados, galones_tanqueados, ruta_voucher, codigo_autorizacion, estatus_tanqueo)
                VALUES (NOW(), %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, %s, 'Aprobado')
            """, (
                empresa_nombre,
                empresa_id,
                placa,
                nombre_operador,
                usuario_id,
                tipo_viaje,
                km_hora_tanqueo,
                kilometraje_recorrido,
                galones_aprobados,
                codigo_autorizacion
            ))

            # 7. Auditoría estricta en registro_operaciones_bqa_one
            registrar_auditoria_operador(cur, 'SOLICITAR_AUTORIZACION_TANQUEO', {
                'placa': placa,
                'consecutivo': consecutivo,
                'tipo_viaje': tipo_viaje,
                'destino': destino_texto,
                'origen_lat': origen_lat,
                'origen_lng': origen_lng,
                'km_hora_tanqueo': km_hora_tanqueo,
                'ultimo_kilometraje': ultimo_km,
                'kilometraje_acumulado_delta': kilometraje_recorrido,
                'distancia_km': distancia_estimada,
                'media_rendimiento_km_gal': media_rendimiento,
                'galones_aprobados': galones_aprobados,
                'codigo_autorizacion': codigo_autorizacion,
                'estatus_tanqueo': 'Aprobado',
                'telefono_operador': telefono_operador
            })

            mysql.connection.commit()
            cur.close()

            # 8. Despacho de notificación vía Telegram Bot API (Integración BQA-ONE Opt-in)
            telegram_bot_token = "9048182085:AAEKMgL6cCWbybgZtvbQfov29B-FIJ1uWNo" 
            
            # Consultamos el ID de Telegram (chat_id) directamente desde la tabla usuarios
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            cur.execute("""
                SELECT telegram_id 
                FROM usuarios 
                WHERE cedula = %s AND empresa_id = %s 
                LIMIT 1
            """, (cedula_op, empresa_id))
            row_tel = cur.fetchone()
            cur.close()

            telegram_chat_id = row_tel.get('telegram_id') if row_tel else None

            mensaje_telegram = (
                f"⛽ *AUTORIZACIÓN DE TANQUEO BQA-ONE*\n\n"
                f"🏢 *Empresa:* {empresa_nombre}\n"
                f"🚛 *Placa:* {placa}\n"
                f"👷 *Operador:* {nombre_operador}\n"
                f"📱 *Celular:* {telefono_operador}\n"
                f"🛣️ *Tipo de Viaje:* {tipo_viaje}\n"
                f"📏 *Distancia Estimada:* {distancia_estimada} km\n"
                f"💧 *Galones Aprobados:* {galones_aprobados} gal\n"
                f"🔑 *CÓDIGO DE APROBACIÓN:* `{codigo_autorizacion}`\n\n"
                f"_Digite este código al registrar el voucher de tanqueo._"
            )

            # Despacho en hilo para no bloquear la respuesta HTTP
            def enviar_msj_telegram(token, chat_id, texto):
                if not token or not chat_id:
                    print(f"[TELEGRAM CARGA] ⚠️ No se puede enviar. Destinatario o Token nulos. Teléfono: {telefono_operador}")
                    return
                url_tg = f"https://api.telegram.org/bot{token}/sendMessage"
                try:
                    import requests
                    resp = requests.post(url_tg, json={'chat_id': chat_id, 'text': texto, 'parse_mode': 'Markdown'}, timeout=5)
                    if resp.status_code != 200:
                        print(f"[TELEGRAM CARGA] ⚠️ Error API: {resp.text}")
                except Exception as tg_err:
                    print(f"[TELEGRAM CARGA] ⚠️ Error de red despachando mensaje: {tg_err}")

            if telegram_chat_id:
                import threading
                hilo_tg = threading.Thread(target=enviar_msj_telegram, args=(telegram_bot_token, telegram_chat_id, mensaje_telegram))
                hilo_tg.daemon = True
                hilo_tg.start()
            else:
                print(f"[TELEGRAM DISPATCHER LOG] (Usuario sin ID de chat vinculado, Tel: {telefono_operador}): {mensaje_telegram}")

            return jsonify({
                "status": "success",
                "tipo_viaje": tipo_viaje,
                "distancia_km": distancia_estimada,
                "galones_aprobados": galones_aprobados,
                "codigo_autorizacion": codigo_autorizacion
            }), 200

        except Exception as e:
            mysql.connection.rollback()
            cur.close()
            error_msg = str(e).lower()
            if "deadlock" in error_msg or "lock wait timeout" in error_msg:
                import time
                time.sleep(0.5)
                continue
            return jsonify({"status": "error", "message": str(e)}), 500

    return jsonify({"status": "error", "message": "Fricción de base de datos persistente al autorizar tanqueo."}), 500
# ==============================================================================
# 6. ONBOARDING ASISTIDO DE TELEGRAM (WEBHOOK A DEMANDA)
# ==============================================================================
@bp_flotacarga.route('/api/flota/despertar_webhook_telegram', methods=['POST'])
@login_required_custom
@operador_flota_required
def despertar_webhook_telegram():
    """
    Activa un hilo temporal que consume updates de Telegram directamente vía REST.
    Se aísla la conexión DB para no quebrar el hilo fuera del contexto de Flask.
    """
    import MySQLdb
    
    usuario_id = session.get('usuario_id')
    empresa_id = session.get('empresa_id')
    
    # Obtener credenciales directas desde Flask config (Evita hardcode local/prod)
    db_host = current_app.config['MYSQL_HOST']
    db_user = current_app.config['MYSQL_USER']
    db_pass = current_app.config['MYSQL_PASSWORD']
    db_name = current_app.config['MYSQL_DB']
    
    TOKEN = "9048182085:AAEKMgL6cCWbybgZtvbQfov29B-FIJ1uWNo"

    def cazar_contacto_temporal(u_id, e_id, d_host, d_user, d_pass, d_name):
        url_updates = f"https://api.telegram.org/bot{TOKEN}/getUpdates"
        url_send = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
        
        tiempo_inicio = time.time()
        ultimo_update_id = 0
        
        while (time.time() - tiempo_inicio) < 180: # Ampliado a 3 minutos
            try:
                resp = requests.get(f"{url_updates}?offset={ultimo_update_id+1}&timeout=5", timeout=10).json()
                if resp.get('ok') and resp.get('result'):
                    for update in resp['result']:
                        ultimo_update_id = update['update_id']
                        
                        msg = update.get('message', {})
                        chat_id = msg.get('chat', {}).get('id')
                        
                        if msg.get('contact'):
                            tel = str(msg['contact'].get('phone_number', '')).replace("+", "").replace(" ", "")
                            tel_busqueda = tel[-9:] 
                            
                            conn = None
                            try:
                                # CONEXIÓN ABSOLUTAMENTE CRUDA Y AISLADA
                                conn = MySQLdb.connect(host=d_host, user=d_user, passwd=d_pass, db=d_name, connect_timeout=10)
                                cur = conn.cursor(MySQLdb.cursors.DictCursor)
                                
                                cur.execute("""
                                    SELECT id, nombre FROM usuarios 
                                    WHERE telefono LIKE %s AND id = %s AND empresa_id = %s
                                """, (f"%{tel_busqueda}", u_id, e_id))
                                
                                user_valido = cur.fetchone()
                                
                                if user_valido:
                                    cur.execute("UPDATE usuarios SET telegram_id = %s WHERE id = %s", (str(chat_id), u_id))
                                    conn.commit()
                                    requests.post(url_send, json={'chat_id': chat_id, 'text': f"✅ ¡Vínculo exitoso para {user_valido['nombre']}!\nYa estás conectado al sistema BQA-ONE."})
                                    cur.close()
                                    conn.close()
                                    return 
                                else:
                                    requests.post(url_send, json={'chat_id': chat_id, 'text': "❌ El número no coincide con tu usuario en sesión. Verifica e intenta de nuevo."})
                                    cur.close()
                            except Exception as e_db:
                                print(f"Error Crudo DB Webhook: {e_db}")
                                requests.post(url_send, json={'chat_id': chat_id, 'text': "Error interno de servidor al conectar con la base de datos."})
                            finally:
                                if conn: conn.close()
                                
                        elif msg.get('text', '').startswith('/start'):
                            teclado = {
                                "keyboard": [[{"text": "📱 Compartir mi número", "request_contact": True}]],
                                "resize_keyboard": True,
                                "one_time_keyboard": True
                            }
                            requests.post(url_send, json={
                                'chat_id': chat_id, 
                                'text': "👋 ¡Hola! Por favor, presiona el botón de abajo para enviar tu contacto y completar el enlace con BQA-ONE:",
                                'reply_markup': teclado
                            })
                                
            except Exception as e_req:
                pass
            time.sleep(2) 
            
    import threading
    # Le inyectamos las credenciales planas al Thread para que sobreviva
    hilo_cazador = threading.Thread(target=cazar_contacto_temporal, args=(usuario_id, empresa_id, db_host, db_user, db_pass, db_name))
    hilo_cazador.daemon = True
    hilo_cazador.start()

    return jsonify({"status": "success", "message": "Webhook cazador iniciado"})

@bp_flotacarga.route('/api/flota/verificar_enlace_telegram', methods=['GET'])
@login_required_custom
def verificar_enlace_telegram():
    usuario_id = session.get('usuario_id')
    
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    cur.execute("SELECT telegram_id FROM usuarios WHERE id = %s", (usuario_id,))
    usr = cur.fetchone()
    cur.close()
    
    enlazado = True if (usr and usr.get('telegram_id')) else False
    return jsonify({"status": "success", "enlazado": enlazado})


@bp_flotacarga.route('/api/flota/registrar_tanqueo', methods=['POST'])
@login_required_custom
@operador_flota_required
def registrar_tanqueo_fisico():
    if 'usuario_id' not in session or 'placa_prelogueada' not in session:
        return jsonify({"status": "error", "message": "Sesión inválida o vehículo no logueado"}), 401

    empresa_id = session.get('empresa_id')
    empresa_nombre = session.get('empresa') or 'Sistema'
    placa = session.get('placa_prelogueada')
    usuario_id = session.get('usuario_id')
    consecutivo = session.get('consecutivo_viaje', 'SIN-RUTA')

    datos = request.get_json(silent=True) or {}
    codigo_autorizacion = str(datos.get('codigo_autorizacion', '')).strip().upper()
    
    # Reemplazamos los posibles 'O', 'I' que el usuario pueda escribir por error
    # (O -> 0, I -> 1)
    codigo_autorizacion = codigo_autorizacion.replace('O', '0').replace('I', '1')

    galones_tanqueados = datos.get('galones_tanqueados')
    valor_tanqueo = datos.get('valor_tanqueo')
    km_hora_tanqueo_raw = datos.get('km_hora_tanqueo')
    latitud = datos.get('latitud')
    longitud = datos.get('longitud')

    if not codigo_autorizacion or galones_tanqueados is None or valor_tanqueo is None:
        return jsonify({"status": "error", "message": "Faltan datos obligatorios para registrar el tanqueo."}), 400

    galones_tanqueados = float(galones_tanqueados)
    valor_tanqueo = float(valor_tanqueo)

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            captura_odometro_manual = obtener_captura_odometro_manual(cur, empresa_id)

            if captura_odometro_manual:
                if km_hora_tanqueo_raw is None:
                    cur.close()
                    return jsonify({"status": "error", "message": "El kilometraje del odómetro es obligatorio."}), 400
                try:
                    km_hora_tanqueo = int(float(km_hora_tanqueo_raw))
                except ValueError:
                    cur.close()
                    return jsonify({"status": "error", "message": "El kilometraje debe ser un número entero."}), 400
            else:
                cur.execute("SELECT COALESCE(odometro_virtual_km, 0) as odo_virtual FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1", (placa, empresa_id))
                row_odo = cur.fetchone()
                km_hora_tanqueo = int(round(float(row_odo['odo_virtual']))) if row_odo and row_odo.get('odo_virtual') is not None else 0

            # 1. Bloqueo pesimista sobre la autorización
            cur.execute("""
                SELECT id, galones_aprobados, estatus_tanqueo, fecha_hora 
                FROM autorizaciones_tanqueo_flota 
                WHERE codigo_autorizacion = %s AND placa = %s AND id_empresa = %s
                FOR UPDATE
            """, (codigo_autorizacion, placa, empresa_id))
            auth = cur.fetchone()

            if not auth:
                mysql.connection.rollback()
                cur.close()
                return jsonify({"status": "error", "message": f"Error: Código de autorización ({codigo_autorizacion}) no encontrado o no pertenece a este vehículo."}), 404

            if auth['estatus_tanqueo'] != 'Aprobado':
                mysql.connection.rollback()
                cur.close()
                return jsonify({"status": "error", "message": f"Esta autorización ya no es válida (Estado actual: {auth['estatus_tanqueo']})."}), 400

            fecha_autorizacion = auth['fecha_hora']
            galones_aprobados = float(auth['galones_aprobados'])

            # 2. Validación Anti-Retroceso y Cálculo del Delta EXCLUSIVO contra autorizaciones pasadas
            cur.execute("""
                SELECT MAX(km_hora_tanqueo) as ultimo_km 
                FROM autorizaciones_tanqueo_flota 
                WHERE placa = %s AND id_empresa = %s AND estatus_tanqueo = 'Completado'
            """, (placa, empresa_id))
            row_km = cur.fetchone()
            
            ultimo_km = None
            if row_km and row_km['ultimo_km'] is not None:
                ultimo_km = int(row_km['ultimo_km'])
            
            kilometraje_recorrido = 0
            if ultimo_km is not None:
                if captura_odometro_manual and km_hora_tanqueo < ultimo_km:
                    mysql.connection.rollback()
                    cur.close()
                    return jsonify({"status": "error", "message": f"Inconsistencia: El kilometraje del odómetro ({km_hora_tanqueo}) es menor al último tanqueo registrado ({ultimo_km})."}), 400
                kilometraje_recorrido = max(0, km_hora_tanqueo - ultimo_km)
            else:
                kilometraje_recorrido = 0
            diferencia_galones = galones_aprobados - galones_tanqueados

            # 3. Cálculo de Rendimiento Mensual Acotado a la fecha del tanqueo
            cur.execute("""
                SELECT SUM(kilometraje_recorrido) as suma_km, SUM(galones_tanqueados) as suma_galones
                FROM autorizaciones_tanqueo_flota
                WHERE placa = %s AND id_empresa = %s 
                AND MONTH(fecha_hora) = MONTH(%s) AND YEAR(fecha_hora) = YEAR(%s)
                AND fecha_hora <= %s AND estatus_tanqueo = 'Completado'
            """, (placa, empresa_id, fecha_autorizacion, fecha_autorizacion, fecha_autorizacion))
            historico = cur.fetchone()

            suma_km_historico = int(historico['suma_km'] or 0)
            suma_galones_historico = float(historico['suma_galones'] or 0)

            total_km_mes = suma_km_historico + kilometraje_recorrido
            total_galones_mes = suma_galones_historico + galones_tanqueados

            rendimiento_km_gal = 0
            rendimiento_gal_km = 0
            if total_galones_mes > 0:
                rendimiento_km_gal = round(total_km_mes / total_galones_mes, 2)
            if total_km_mes > 0:
                rendimiento_gal_km = round(total_galones_mes / total_km_mes, 4)

            # 4. Auditoría contra Límites del Vehículo
            cur.execute("""
                SELECT limite_minimo_rend_combustible, limite_maximo_rend_combustible 
                FROM vehiculos 
                WHERE placa = %s AND id_empresa = %s
            """, (placa, empresa_id))
            vh = cur.fetchone()

            dictamen = "DESCONOCIDO (Sin límites configurados)"
            if vh and vh.get('limite_minimo_rend_combustible') is not None and vh.get('limite_maximo_rend_combustible') is not None:
                lim_min = float(vh['limite_minimo_rend_combustible'])
                lim_max = float(vh['limite_maximo_rend_combustible'])
                
                if rendimiento_km_gal < lim_min:
                    dictamen = "MAL (Exceso de consumo)"
                elif lim_min <= rendimiento_km_gal <= lim_max:
                    dictamen = "NORMAL (Dentro del rango)"
                else:
                    dictamen = "ÓPTIMO (Rendimiento superior)"

            # 5. Buscar Tanqueos Pendientes
            cur.execute("""
                SELECT COUNT(id) as pendientes 
                FROM autorizaciones_tanqueo_flota 
                WHERE placa = %s AND id_empresa = %s 
                AND MONTH(fecha_hora) = MONTH(NOW()) AND YEAR(fecha_hora) = YEAR(NOW())
                AND estatus_tanqueo = 'Aprobado' AND id != %s
            """, (placa, empresa_id, auth['id']))
            pendientes = cur.fetchone()
            tanqueos_pendientes = pendientes['pendientes'] if pendientes else 0

            # 6. Actualizar la Fila
            cur.execute("""
                UPDATE autorizaciones_tanqueo_flota 
                SET km_hora_tanqueo = %s, kilometraje_recorrido = %s, galones_tanqueados = %s, 
                    valor_tanqueo = %s, diferencia_galones = %s, rendimiento_km_gal = %s, 
                    rendimiento_gal_km = %s, estatus_tanqueo = 'Completado'
                WHERE id = %s
            """, (
                km_hora_tanqueo, kilometraje_recorrido, galones_tanqueados, 
                valor_tanqueo, diferencia_galones, rendimiento_km_gal, 
                rendimiento_gal_km, auth['id']
            ))

            # 7. Registrar Evento en Bitácora
            cur.execute("""
                INSERT INTO bitacora_viajes_flotacarga 
                (id_empresa, placa, id_usuario, consecutivo_viaje, tipo_evento, kilometraje_evento, latitud, longitud, fecha_hora_inicio, descripcion)
                VALUES (%s, %s, %s, %s, 'TANQUEO', %s, %s, %s, NOW(), %s)
            """, (empresa_id, placa, usuario_id, consecutivo, km_hora_tanqueo, latitud, longitud, f'Redención Código: {codigo_autorizacion}'))

            # 8. Auditoría BQA-ONE (Regla 8)
            registrar_auditoria_operador(cur, 'REGISTRAR_TANQUEO_FISICO', {
                'placa': placa,
                'consecutivo': consecutivo,
                'codigo_autorizacion': codigo_autorizacion,
                'km_hora_tanqueo': km_hora_tanqueo,
                'kilometraje_acumulado_delta': kilometraje_recorrido,
                'galones_aprobados': galones_aprobados,
                'galones_tanqueados': galones_tanqueados,
                'valor_tanqueo': valor_tanqueo,
                'diferencia_galones': diferencia_galones,
                'rendimiento_km_gal': rendimiento_km_gal,
                'rendimiento_gal_km': rendimiento_gal_km,
                'dictamen': dictamen,
                'tanqueos_pendientes': tanqueos_pendientes
            })

            mysql.connection.commit()
            cur.close()

            return jsonify({
                "status": "success",
                "diferencia_galones": round(diferencia_galones, 2),
                "rendimiento_km_gal": round(rendimiento_km_gal, 2),
                "dictamen": dictamen,
                "tanqueos_pendientes": tanqueos_pendientes
            }), 200

        except Exception as e:
            mysql.connection.rollback()
            cur.close()
            error_msg = str(e).lower()
            if "deadlock" in error_msg or "lock wait timeout" in error_msg:
                time.sleep(0.5)
                continue
            return jsonify({"status": "error", "message": str(e)}), 500

    return jsonify({"status": "error", "message": "Fricción de base de datos al registrar tanqueo."}), 500