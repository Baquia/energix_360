# MÓDULO: MANTENIMIENTO | SUBMÓDULO: CONTROLADOR_MANTENIMIENTO | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_controlador_mantenimiento.py

import io
import os
import json
import time
import random
from decimal import Decimal
from functools import wraps
from datetime import datetime, date

import MySQLdb.cursors
from flask import (
    Blueprint, render_template, session, jsonify, send_file,
    current_app, redirect, url_for, flash, request
)
from werkzeug.utils import secure_filename
from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

try:
    from fpdf import FPDF
except ImportError:
    FPDF = None

bp_controlador_mantenimiento = Blueprint('controlador_mantenimiento', __name__)


# ==============================================================================
# CABECERAS ANTI-CACHÉ HTTP PARA RESPUESTAS EN LÍNEA / TIEMPO REAL
# ==============================================================================
@bp_controlador_mantenimiento.after_request
def _aplicar_no_cache_controlador(response):
    if request.path.startswith('/api/mantenimiento/'):
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA (PAQUETE MANTENIMIENTO + ROL GRANULAR)
# ==============================================================================
def _es_solicitud_api_mant_ctrl():
    return (
        request.path.startswith('/api/mantenimiento/')
        or request.path.startswith('/api/')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def controlador_mantenimiento_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
        tipo_empresa = str(session.get('tipo_empresa', '')).strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        # Capa 1: Paquete SaaS Plug & Play 'MANTENIMIENTO' (con bypass corporativo 901811727)
        if not empresa_tiene_paquete_activo('MANTENIMIENTO'):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete MANTENIMIENTO.'
            if _es_solicitud_api_mant_ctrl():
                return jsonify({'success': False, 'status': 'error', 'error': msg_pkg, 'message': msg_pkg}), 403
            flash(msg_pkg, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        # Capa 2: Rol operativo o permiso granular de administrador_operaciones
        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_corporativos = {
            'controlador_mantenimiento',
            'webmaster_controlador_mantenimiento',
            'gestor_flotacarga',
            'controlador_flotacarga',
            'controlador_transportecarga',
            'controlador_logistica',
            'admin_general',
            'webmaster',
            'webmaster_admin',
            'gerente_bqa'
        }
        perfiles_directos = {
            'controlador_mantenimiento',
            'webmaster_controlador_mantenimiento',
            'gestor_flotacarga',
            'controlador_flotacarga',
            'controlador_transportecarga',
            'controlador_logistica',
            'admin_general'
        }

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos:
            autorizado = True
        elif perfil in perfiles_directos:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_mantenimiento'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: No cuenta con permisos para el módulo de Controlador de Mantenimiento.'
            if _es_solicitud_api_mant_ctrl():
                return jsonify({'success': False, 'status': 'error', 'error': msg_rol, 'message': msg_rol}), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# GESTIÓN DE ESTADO Y CACHÉ DE PULSO EN current_app.config (REGLA 2: CERO GLOBAL)
# ==============================================================================
def _obtener_empresa_id_sesion():
    """
    Resolución unificada del identificador multi-tenant de la empresa en sesión
    para garantizar 100% de simetría entre lecturas (GET) y escrituras (POST).
    """
    return str(session.get('empresa_id') or session.get('nit') or '').strip()


def _refrescar_snapshot_lectura():
    """
    Cierra cualquier transacción de lectura abierta previamente en el hilo del pool
    (InnoDB REPEATABLE READ), forzando que el siguiente SELECT lea los últimos
    datos confirmados en tiempo real.
    """
    try:
        mysql.connection.commit()
    except Exception:
        pass


def _obtener_cache_pulso_ctrl():
    cache = current_app.config.setdefault('BQA_MANT_CTRL_PULSO_CACHE_V1', {})
    if len(cache) > 1000:
        ahora = time.monotonic()
        expiradas = [k for k, v in list(cache.items()) if (ahora - v.get('ts', 0)) > 15.0]
        for k in expiradas:
            cache.pop(k, None)
        if len(cache) > 1000:
            cache.clear()
    return cache


def _invalidar_pulso_controlador(empresa_id):
    if not empresa_id:
        return
    cache = current_app.config.get('BQA_MANT_CTRL_PULSO_CACHE_V1')
    if isinstance(cache, dict):
        cache.pop(str(empresa_id), None)


def _invalidar_pulso_operador_ctrl(empresa_id, id_tecnico):
    """
    Invalida de inmediato la caché de pulso del operador asignado en current_app.config
    para que su terminal detecte el nuevo PQR en tiempo real.
    """
    if not empresa_id or not id_tecnico:
        return
    cache = current_app.config.get('BQA_MANT_OPER_PULSO_CACHE_V1')
    if isinstance(cache, dict):
        cache.pop(f"{empresa_id}:{id_tecnico}", None)


# ==============================================================================
# GESTIÓN SEGURA DE ARCHIVOS PDF DE SOPORTE DOCUMENTAL DE ACTIVOS
# ==============================================================================
def _obtener_raices_uploads_candidatas():
    """
    Retorna las raíces candidatas del proyecto donde reside la carpeta 'uploads/',
    priorizando el directorio raíz existente del ecosistema BQA-ONE.
    """
    app_root = os.path.abspath(current_app.root_path)
    parent_root = os.path.abspath(os.path.join(app_root, '..'))
    raices = []

    cfg_upload = current_app.config.get('UPLOAD_FOLDER')
    if cfg_upload:
        cfg_abs = os.path.abspath(str(cfg_upload))
        if os.path.basename(cfg_abs).lower() == 'uploads':
            raices.append(os.path.dirname(cfg_abs))
        else:
            raices.append(cfg_abs)

    if os.path.basename(app_root).lower() == 'app':
        raices.extend([parent_root, app_root])
    else:
        raices.extend([app_root, parent_root])

    if current_app.static_folder:
        raices.append(os.path.abspath(current_app.static_folder))

    ordenadas = []
    for r in raices:
        if r and r not in ordenadas:
            ordenadas.append(r)
    return ordenadas


def _obtener_directorio_base_uploads():
    candidatas = _obtener_raices_uploads_candidatas()
    for base in candidatas:
        if os.path.isdir(os.path.join(base, 'uploads')):
            return base
    return candidatas[0]


def _validar_archivo_pdf_entrante(archivo_storage):
    """
    Valida estrictamente que el archivo adjunto sea un PDF auténtico:
    1) Extensión .pdf
    2) MIME application/pdf
    3) Cabecera binaria %PDF- y tamaño máximo de 20 MB
    Retorna tupla (pdf_bytes, mensaje_error).
    """
    if not archivo_storage:
        return None, None

    nombre_original = str(archivo_storage.filename or '').strip()
    if not nombre_original:
        return None, None

    _, ext = os.path.splitext(nombre_original)
    if ext.lower() != '.pdf':
        return None, 'Formato no permitido: únicamente se aceptan archivos en formato PDF (.pdf).'

    mime_recibido = str(archivo_storage.mimetype or archivo_storage.content_type or '').strip().lower()
    if mime_recibido not in ('application/pdf', 'application/x-pdf'):
        return None, 'Tipo de archivo inválido: solo se permite cargar documentos PDF.'

    pdf_bytes = archivo_storage.read()
    if not pdf_bytes:
        return None, 'El archivo PDF seleccionado está vacío.'

    limite_bytes = 20 * 1024 * 1024
    if len(pdf_bytes) > limite_bytes:
        return None, 'El archivo PDF supera el tamaño máximo permitido de 20 MB.'

    if not pdf_bytes.startswith(b'%PDF-'):
        return None, 'El contenido del archivo no corresponde a un documento PDF válido.'

    return pdf_bytes, None


def _guardar_pdf_soporte_activo(pdf_bytes, empresa_id, id_activo):
    """
    Almacena físicamente el PDF en uploads/mantenimiento/activos/<id_empresa>/
    y retorna (ruta_relativa_bd, ruta_absoluta_disco).
    """
    empresa_segura = secure_filename(str(empresa_id).strip()) or 'empresa'
    base_uploads = _obtener_directorio_base_uploads()
    dir_destino = os.path.realpath(
        os.path.join(base_uploads, 'uploads', 'mantenimiento', 'activos', empresa_segura)
    )
    os.makedirs(dir_destino, exist_ok=True)

    sello_tiempo = int(time.time() * 1000)
    nombre_archivo = secure_filename(f"ACT_{int(id_activo)}_{sello_tiempo}.pdf")
    ruta_absoluta = os.path.realpath(os.path.join(dir_destino, nombre_archivo))

    prefijo_seguro = os.path.normcase(dir_destino) + os.sep
    if not os.path.normcase(ruta_absoluta).startswith(prefijo_seguro):
        raise ValueError('Ruta de destino fuera del directorio autorizado de la empresa.')

    with open(ruta_absoluta, 'wb') as f_out:
        f_out.write(pdf_bytes)

    ruta_relativa = f"uploads/mantenimiento/activos/{empresa_segura}/{nombre_archivo}"
    return ruta_relativa, ruta_absoluta


def _resolver_archivo_soporte_activo(ruta_relativa_db, empresa_id):
    """
    Resuelve de forma segura la ruta física de un PDF almacenado verificando
    confinamiento estricto al directorio multi-tenant de la empresa activa.
    """
    ruta_limpia = str(ruta_relativa_db or '').strip().replace('\\', '/').lstrip('/')
    if not ruta_limpia or not ruta_limpia.lower().endswith('.pdf'):
        return None

    partes = [p for p in ruta_limpia.split('/') if p]
    if '..' in partes or len(partes) < 5:
        return None
    if partes[0] != 'uploads' or partes[1] != 'mantenimiento' or partes[2] != 'activos':
        return None

    empresa_segura = secure_filename(str(empresa_id).strip()) or 'empresa'
    if partes[3] != empresa_segura:
        return None

    for base in _obtener_raices_uploads_candidatas():
        dir_autorizado = os.path.realpath(
            os.path.join(base, 'uploads', 'mantenimiento', 'activos', empresa_segura)
        )
        candidato_abs = os.path.realpath(os.path.join(base, *partes))
        prefijo_seguro = os.path.normcase(dir_autorizado) + os.sep
        if os.path.normcase(candidato_abs).startswith(prefijo_seguro) and os.path.isfile(candidato_abs):
            return candidato_abs

    return None


def _eliminar_archivo_soporte_activo(ruta_relativa_db, empresa_id):
    try:
        abs_path = _resolver_archivo_soporte_activo(ruta_relativa_db, empresa_id)
        if abs_path and os.path.isfile(abs_path):
            os.remove(abs_path)
    except Exception as e:
        current_app.logger.warning(f"No se pudo eliminar archivo PDF anterior de activo: {e}")


def _asegurar_esquema_inspecciones_ctrl():
    """
    Garantiza una única vez por proceso (usando current_app.config) que todas las tablas
    del módulo cuenten con sus columnas e índices compuestos sin generar Metadata Locks.
    """
    if current_app.config.get('BQA_MANT_SCHEMA_READY_V4'):
        return

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS clientes_empresa (
                id INT AUTO_INCREMENT PRIMARY KEY,
                empresa VARCHAR(255) NOT NULL,
                id_empresa VARCHAR(50) NOT NULL,
                cliente_empresa VARCHAR(255) NOT NULL,
                id_cliente_empresa VARCHAR(60) NOT NULL,
                fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_cli_emp_nit (id_empresa, id_cliente_empresa)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS sedes_cliente_empresa (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa VARCHAR(50) NOT NULL,
                empresa VARCHAR(255) NOT NULL,
                id_cliente_empresa VARCHAR(60) NOT NULL,
                cliente_empresa VARCHAR(255) NOT NULL,
                sede TEXT NOT NULL,
                fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_sede_emp_cli (id_empresa, id_cliente_empresa)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS activos_cliente_empresa (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa VARCHAR(50) NOT NULL,
                empresa VARCHAR(255) NOT NULL,
                propiedad VARCHAR(40) NOT NULL,
                id_cliente_empresa VARCHAR(60) NULL,
                cliente_empresa VARCHAR(255) NULL,
                clase VARCHAR(100) NOT NULL,
                ubicacion VARCHAR(255) NOT NULL,
                nombre VARCHAR(255) NOT NULL,
                codigo_interno VARCHAR(100) NULL,
                tipo_documento_soporte VARCHAR(60) NULL,
                ruta_documento_pdf VARCHAR(255) NULL,
                estado_activo VARCHAR(30) DEFAULT 'ACTIVO',
                fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_act_emp_prop (id_empresa, propiedad),
                INDEX idx_act_emp_cli (id_empresa, id_cliente_empresa)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS pqrs_whatsapp_mantenimiento (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa VARCHAR(50) NOT NULL,
                empresa VARCHAR(255) NOT NULL,
                radicado_pqr VARCHAR(60) NOT NULL,
                telefono_whatsapp VARCHAR(40) NOT NULL,
                nombre_reportante VARCHAR(255) NOT NULL,
                tipo_pqr VARCHAR(60) NOT NULL,
                propiedad VARCHAR(40) NOT NULL,
                id_cliente_empresa VARCHAR(60) NULL,
                cliente_empresa VARCHAR(255) NULL,
                ubicacion VARCHAR(255) NOT NULL,
                id_activo INT NULL,
                clase_activo VARCHAR(100) NULL,
                nombre_activo VARCHAR(255) NOT NULL,
                mensaje_bot TEXT NOT NULL,
                canal_origen VARCHAR(50) DEFAULT 'WHATSAPP_BOT',
                id_tecnico_asignado VARCHAR(50) NULL,
                nombre_tecnico_asignado VARCHAR(255) NULL,
                id_orden_maestra INT NULL,
                estado_pqr VARCHAR(40) DEFAULT 'PENDIENTE',
                fecha_recepcion DATETIME DEFAULT CURRENT_TIMESTAMP,
                fecha_asignacion DATETIME NULL,
                fecha_cierre DATETIME NULL,
                INDEX idx_pqrs_emp_tec_est (id_empresa, id_tecnico_asignado, estado_pqr)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS maestra_gestion_activos (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa VARCHAR(50) NOT NULL,
                empresa VARCHAR(255) NOT NULL,
                id_activo INT NULL,
                id_pqr INT NULL,
                propiedad VARCHAR(40) NOT NULL,
                id_cliente_empresa VARCHAR(60) NULL,
                cliente_empresa VARCHAR(255) NULL,
                clase VARCHAR(100) NOT NULL,
                ubicacion VARCHAR(255) NOT NULL,
                nombre VARCHAR(255) NOT NULL,
                tipo_intervencion VARCHAR(40) NOT NULL,
                id_tecnico VARCHAR(50) NULL,
                nombre_tecnico VARCHAR(255) NULL,
                descripcion_intervencion TEXT NULL,
                proveedor_ejecutor VARCHAR(255) NULL,
                costo_repuestos DECIMAL(14,2) DEFAULT 0.00,
                costo_mano_obra DECIMAL(14,2) DEFAULT 0.00,
                costo_otros DECIMAL(14,2) DEFAULT 0.00,
                costo_total DECIMAL(14,2) DEFAULT 0.00,
                estado VARCHAR(40) DEFAULT 'ASIGNADO',
                fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP,
                fecha_ejecucion DATETIME NULL,
                INDEX idx_maestra_emp_tec_est (id_empresa, id_tecnico, estado)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS mantenimiento_inspecciones (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa VARCHAR(50) NOT NULL,
                usuario_id VARCHAR(50) NOT NULL,
                id_local VARCHAR(100) NOT NULL,
                cliente VARCHAR(255),
                ubicacion VARCHAR(255),
                fecha_inspeccion DATETIME,
                encargado_nombre VARCHAR(255),
                firma_base64 VARCHAR(255),
                firma_operador_base64 VARCHAR(255),
                foto_encargado_base64 VARCHAR(255),
                latitud DECIMAL(10,8),
                longitud DECIMAL(11,8),
                id_pqr INT NULL,
                radicado_pqr VARCHAR(60) NULL,
                id_orden_maestra INT NULL,
                propiedad VARCHAR(40) NULL,
                id_cliente_empresa VARCHAR(60) NULL,
                cliente_empresa VARCHAR(255) NULL,
                nombre_activo VARCHAR(255) NULL,
                clase_activo VARCHAR(100) NULL,
                tipo_intervencion VARCHAR(40) NULL,
                detalle_pqr TEXT NULL,
                fecha_sincronizacion DATETIME DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY unique_local_empresa (id_local, id_empresa),
                INDEX idx_mant_insp_emp_fecha (id_empresa, fecha_inspeccion),
                INDEX idx_mant_insp_emp_pqr (id_empresa, id_pqr),
                INDEX idx_mant_insp_emp_orden (id_empresa, id_orden_maestra)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS mantenimiento_inspeccion_items (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_inspeccion INT NOT NULL,
                id_empresa VARCHAR(50) NOT NULL,
                nombre VARCHAR(255),
                hallazgo VARCHAR(100),
                observaciones TEXT,
                foto_base64 VARCHAR(255),
                INDEX idx_mant_items_emp_insp (id_empresa, id_inspeccion),
                FOREIGN KEY (id_inspeccion) REFERENCES mantenimiento_inspecciones(id) ON DELETE CASCADE
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        migraciones = [
            "ALTER TABLE sedes_cliente_empresa ADD COLUMN fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP",
            "ALTER TABLE activos_cliente_empresa ADD COLUMN codigo_interno VARCHAR(100) NULL",
            "ALTER TABLE activos_cliente_empresa ADD COLUMN tipo_documento_soporte VARCHAR(60) NULL AFTER codigo_interno",
            "ALTER TABLE activos_cliente_empresa ADD COLUMN ruta_documento_pdf VARCHAR(255) NULL AFTER tipo_documento_soporte",
            "ALTER TABLE activos_cliente_empresa ADD COLUMN estado_activo VARCHAR(30) DEFAULT 'ACTIVO'",
            "ALTER TABLE activos_cliente_empresa ADD COLUMN fecha_registro DATETIME DEFAULT CURRENT_TIMESTAMP",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN firma_operador_base64 VARCHAR(255) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN latitud DECIMAL(10,8) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN longitud DECIMAL(11,8) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN id_pqr INT NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN radicado_pqr VARCHAR(60) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN id_orden_maestra INT NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN propiedad VARCHAR(40) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN id_cliente_empresa VARCHAR(60) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN cliente_empresa VARCHAR(255) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN nombre_activo VARCHAR(255) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN clase_activo VARCHAR(100) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN tipo_intervencion VARCHAR(40) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN detalle_pqr TEXT NULL",
            "ALTER TABLE mantenimiento_inspeccion_items ADD COLUMN observaciones TEXT NULL",
            "CREATE INDEX idx_cli_emp_nit ON clientes_empresa (id_empresa, id_cliente_empresa)",
            "CREATE INDEX idx_sede_emp_cli ON sedes_cliente_empresa (id_empresa, id_cliente_empresa)",
            "CREATE INDEX idx_mant_insp_emp_fecha ON mantenimiento_inspecciones (id_empresa, fecha_inspeccion)",
            "CREATE INDEX idx_mant_insp_emp_pqr ON mantenimiento_inspecciones (id_empresa, id_pqr)",
            "CREATE INDEX idx_mant_insp_emp_orden ON mantenimiento_inspecciones (id_empresa, id_orden_maestra)",
            "CREATE INDEX idx_maestra_emp_tec_est ON maestra_gestion_activos (id_empresa, id_tecnico, estado)",
            "CREATE INDEX idx_pqrs_emp_tec_est ON pqrs_whatsapp_mantenimiento (id_empresa, id_tecnico_asignado, estado_pqr)"
        ]
        for sql_ddl in migraciones:
            try:
                cur.execute(sql_ddl)
            except Exception:
                pass

        mysql.connection.commit()
        current_app.config['BQA_MANT_SCHEMA_READY_V4'] = True
        current_app.config['BQA_MANT_OPER_SCHEMA_READY_V2'] = True
    except Exception as e:
        try:
            mysql.connection.rollback()
        except Exception:
            pass
        current_app.logger.warning(f"Aviso asegurando esquema en controlador mantenimiento: {e}")
    finally:
        if cur:
            cur.close()


def _obtener_catalogos_activos():
    default_cfg = {
        'propiedades': [
            'PROPIO',
            'TERCEROS',
            'PROPIO EN COMODATO'
        ],
        'clases_activo': [
            'CONSTRUCCIÓN',
            'MAQUINARIA',
            'EQUIPO',
            'MUEBLES Y ENSERES',
            'EQUIPO DE COMPUTO',
            'EQUIPO DE COMUNICACIONES'
        ],
        'tipos_documento_soporte': [
            'CONTRATO DE COMODATO',
            'CONTRATO DE ALQUILER',
            'FACTURA DE COMPRA'
        ],
        'tipos_intervencion': [
            'CORRECTIVA',
            'PREVENTIVA'
        ],
        'tipos_pqr': [
            'SOLICITUD_MANTENIMIENTO',
            'PETICION',
            'QUEJA',
            'RECLAMO'
        ],
        'estados_orden': [
            'ASIGNADO',
            'EN_PROCESO',
            'EJECUTADO'
        ]
    }
    return current_app.config.setdefault('BQA_MANT_ACTIVOS_CATALOGOS_V2', default_cfg)


def _resolver_url_volver_mantenimiento():
    perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
    if perfil == 'administrador_operaciones':
        return '/hub_operaciones/dashboard'
    if perfil in ('gestor_flotacarga', 'controlador_flotacarga', 'controlador_transportecarga'):
        return '/gestor_flota/operativa_bp/'
    return '/hub_administracion/dashboard'


def _normalizar_clase_activo(clase_raw):
    catalogos = _obtener_catalogos_activos()
    clases_validas = catalogos['clases_activo']
    valor = str(clase_raw or '').strip().upper()
    mapa_equivalencias = {
        'CONSTRUCCION': 'CONSTRUCCIÓN',
        'CONSTRUCCIÓN': 'CONSTRUCCIÓN',
        'MAQUINARIA': 'MAQUINARIA',
        'EQUIPO': 'EQUIPO',
        'MUEBLES Y ENSERES': 'MUEBLES Y ENSERES',
        'EQUIPO DE COMPUTO': 'EQUIPO DE COMPUTO',
        'EQUIPO DE CÓMPUTO': 'EQUIPO DE COMPUTO',
        'EQUIPO DE COMUNICACIONES': 'EQUIPO DE COMUNICACIONES'
    }
    normalizado = mapa_equivalencias.get(valor, valor)
    return normalizado if normalizado in clases_validas else None


def _normalizar_propiedad(prop_raw):
    catalogos = _obtener_catalogos_activos()
    valor = str(prop_raw or '').strip().upper()
    mapa_prop = {
        'PROPIO': 'PROPIO',
        'TERCEROS': 'TERCEROS',
        'TERCERO': 'TERCEROS',
        'PROPIO EN COMODATO': 'PROPIO EN COMODATO',
        'COMODATO': 'PROPIO EN COMODATO'
    }
    normalizado = mapa_prop.get(valor, valor)
    return normalizado if normalizado in catalogos['propiedades'] else None


def _normalizar_tipo_documento_soporte(tipo_raw):
    catalogos = _obtener_catalogos_activos()
    tipos_validos = catalogos.get('tipos_documento_soporte', [])
    valor = str(tipo_raw or '').strip().upper()
    if not valor or valor in ('SIN_SOPORTE', 'SIN SOPORTE', 'NINGUNO'):
        return None
    mapa_doc = {
        'COMODATO': 'CONTRATO DE COMODATO',
        'CONTRATO COMODATO': 'CONTRATO DE COMODATO',
        'CONTRATO DE COMODATO': 'CONTRATO DE COMODATO',
        'ALQUILER': 'CONTRATO DE ALQUILER',
        'ARRENDAMIENTO': 'CONTRATO DE ALQUILER',
        'CONTRATO ALQUILER': 'CONTRATO DE ALQUILER',
        'CONTRATO DE ALQUILER': 'CONTRATO DE ALQUILER',
        'FACTURA': 'FACTURA DE COMPRA',
        'COMPRA': 'FACTURA DE COMPRA',
        'FACTURA COMPRA': 'FACTURA DE COMPRA',
        'FACTURA DE COMPRA': 'FACTURA DE COMPRA'
    }
    normalizado = mapa_doc.get(valor, valor)
    return normalizado if normalizado in tipos_validos else '__INVALIDO__'


def _inferir_tipo_documento_por_propiedad(propiedad):
    if propiedad == 'PROPIO EN COMODATO':
        return 'CONTRATO DE COMODATO'
    if propiedad == 'TERCEROS':
        return 'CONTRATO DE ALQUILER'
    return 'FACTURA DE COMPRA'


def _limpiar_sufijos_cliente_ctrl(texto_raw):
    texto = str(texto_raw or '').strip()
    sufijos = (
        ' (PROPIO)',
        ' (TERCERO)',
        ' (TERCEROS)',
        ' (PROPIO EN COMODATO)',
        ' (TERCERO - COMODATO)'
    )
    upper_t = texto.upper()
    for suf in sufijos:
        if upper_t.endswith(suf):
            texto = texto[:len(texto) - len(suf)].strip()
            break
    return texto


def _resolver_cliente_y_condicion_informe(fila, empresa_operadora):
    """
    Garantiza que todo informe identifique explícitamente el nombre del cliente
    y su condición: PROPIO o TERCERO (incluyendo modalidad comodato).
    """
    prop = str(fila.get('propiedad') or '').strip().upper()
    cli_guardado = str(fila.get('cliente') or '').strip()
    cli_empresa = _limpiar_sufijos_cliente_ctrl(fila.get('cliente_empresa'))
    emp_op = _limpiar_sufijos_cliente_ctrl(empresa_operadora) or 'Empresa Operadora'
    cli_limpio = _limpiar_sufijos_cliente_ctrl(cli_guardado)

    if not prop:
        upper_cli = cli_guardado.upper()
        if '(PROPIO)' in upper_cli or (cli_limpio and cli_limpio.upper() == emp_op.upper()):
            prop = 'PROPIO'
        elif 'COMODATO' in upper_cli:
            prop = 'PROPIO EN COMODATO'
        else:
            prop = 'TERCEROS'

    if prop == 'PROPIO':
        base = emp_op if not cli_limpio or cli_limpio.upper() == 'INTERNO EMPRESA' else cli_limpio
        return f"{base} (PROPIO)", 'PROPIO', prop
    if prop == 'PROPIO EN COMODATO':
        base = cli_empresa or cli_limpio or 'Cliente Comodato'
        return f"{base} (TERCERO - COMODATO)", 'TERCERO (COMODATO)', prop

    base = cli_empresa or cli_limpio or 'Cliente Tercero'
    return f"{base} (TERCERO)", 'TERCERO', 'TERCEROS'


def _pdf_texto_seguro(valor):
    """
    Normaliza caracteres tipográficos y emojis a ISO-8859-1 (latin-1) seguro
    para evitar excepciones UnicodeEncodeError en el motor FPDF estándar.
    """
    if valor is None:
        return ''
    texto = str(valor)
    reemplazos = {
        '—': '-',
        '–': '-',
        '•': '*',
        '“': '"',
        '”': '"',
        '‘': "'",
        '’': "'",
        '…': '...',
        '\r\n': '\n',
        '\r': '\n'
    }
    for orig, dest in reemplazos.items():
        texto = texto.replace(orig, dest)
    return texto.encode('latin-1', 'replace').decode('latin-1')


def _serializar_valor(val):
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, (datetime, date)):
        return val.strftime('%Y-%m-%d %H:%M:%S') if isinstance(val, datetime) else val.strftime('%Y-%m-%d')
    return val


def _serializar_lista(filas):
    resultado = []
    for f in filas:
        resultado.append({k: _serializar_valor(v) for k, v in dict(f).items()})
    return resultado


def _obtener_contexto_auditoria(cur):
    empresa_id = _obtener_empresa_id_sesion()
    empresa_nombre = str(session.get('empresa') or '').strip()
    usuario_nombre = str(session.get('nombre') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()
    usuario_id = session.get('usuario_id')

    if (not cedula_usr or not usuario_nombre) and usuario_id and empresa_id:
        cur.execute(
            "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (usuario_id, empresa_id)
        )
        row_u = cur.fetchone()
        if row_u:
            if not usuario_nombre:
                usuario_nombre = str(row_u.get('nombre') or '')
            if not cedula_usr:
                cedula_usr = str(row_u.get('cedula') or '')

    if not empresa_nombre and empresa_id:
        cur.execute(
            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (empresa_id,)
        )
        row_e = cur.fetchone()
        if row_e and row_e.get('nombre_comercial'):
            empresa_nombre = str(row_e['nombre_comercial'])

    return {
        'empresa_id': empresa_id,
        'empresa': empresa_nombre or 'Empresa BQA-ONE',
        'usuario': usuario_nombre or 'Controlador Mantenimiento',
        'cedula': cedula_usr or str(usuario_id or 'N/A')
    }


def _registrar_auditoria_bqa(cur, ctx_aud, accion, detalle_dict):
    """
    Cumplimiento estricto Regla 8: Esquema oficial registro_operaciones_bqa_one.
    """
    payload = {'accion': accion}
    payload.update(detalle_dict)
    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one 
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        ctx_aud['empresa'],
        ctx_aud['empresa_id'],
        'B_bp_controlador_mantenimiento.py',
        'controlador_mantenimiento',
        json.dumps(payload, ensure_ascii=False, default=str),
        ctx_aud['usuario'],
        ctx_aud['cedula']
    ))


# ==============================================================================
# CONSULTAS REUTILIZABLES SOBRE LA CONEXIÓN ACTIVA (HIDRATACIÓN 0ms POST-COMMIT)
# ==============================================================================
def _consultar_tecnicos_operadores_interno(cur, empresa_id):
    """
    Retorna EXCLUSIVAMENTE los técnicos con perfil 'operador_mantenimiento'
    vinculados a la empresa del usuario en sesión.
    """
    cur.execute("""
        SELECT id, nombre, cedula, TRIM(perfil) AS perfil
        FROM usuarios
        WHERE empresa_id = %s
          AND LOWER(TRIM(COALESCE(perfil, ''))) = 'operador_mantenimiento'
        ORDER BY nombre ASC, id ASC
    """, (empresa_id,))
    return _serializar_lista(cur.fetchall())


def _consultar_contadores_interno(cur, empresa_id):
    cur.execute("SELECT COUNT(*) AS total FROM clientes_empresa WHERE id_empresa = %s", (empresa_id,))
    total_clientes = int((cur.fetchone() or {}).get('total') or 0)

    cur.execute("SELECT COUNT(*) AS total FROM activos_cliente_empresa WHERE id_empresa = %s", (empresa_id,))
    total_activos = int((cur.fetchone() or {}).get('total') or 0)

    cur.execute(
        "SELECT COUNT(*) AS total FROM pqrs_whatsapp_mantenimiento WHERE id_empresa = %s AND estado_pqr = 'PENDIENTE'",
        (empresa_id,)
    )
    pqrs_pendientes = int((cur.fetchone() or {}).get('total') or 0)

    cur.execute(
        "SELECT COUNT(*) AS total FROM maestra_gestion_activos WHERE id_empresa = %s AND estado IN ('ASIGNADO', 'EN_PROCESO')",
        (empresa_id,)
    )
    ordenes_abiertas = int((cur.fetchone() or {}).get('total') or 0)

    return {
        'total_clientes': total_clientes,
        'total_activos': total_activos,
        'pqrs_pendientes': pqrs_pendientes,
        'ordenes_abiertas': ordenes_abiertas
    }


def _consultar_clientes_y_sedes_interno(cur, empresa_id):
    cur.execute("""
        SELECT c.id, c.id_empresa, c.empresa, c.id_cliente_empresa, c.cliente_empresa,
               (SELECT COUNT(*) FROM sedes_cliente_empresa s
                WHERE s.id_empresa = %s AND s.id_cliente_empresa = c.id_cliente_empresa) AS total_sedes,
               (SELECT COUNT(*) FROM activos_cliente_empresa a
                WHERE a.id_empresa = %s AND a.id_cliente_empresa = c.id_cliente_empresa) AS total_activos
        FROM clientes_empresa c
        WHERE c.id_empresa = %s
        ORDER BY c.id DESC, c.cliente_empresa ASC
    """, (empresa_id, empresa_id, empresa_id))
    clientes = _serializar_lista(cur.fetchall())

    cur.execute("""
        SELECT id, id_empresa, empresa, id_cliente_empresa, cliente_empresa, sede,
               DATE_FORMAT(fecha_registro, '%%Y-%%m-%%d %%H:%%i') AS fecha_registro
        FROM sedes_cliente_empresa
        WHERE id_empresa = %s
        ORDER BY id DESC, cliente_empresa ASC
    """, (empresa_id,))
    sedes_raw = cur.fetchall()

    sedes = []
    for s in sedes_raw:
        raw_sede = s.get('sede')
        if isinstance(raw_sede, (bytes, bytearray)):
            raw_sede = raw_sede.decode('utf-8', 'replace')
        try:
            datos_sede = json.loads(raw_sede) if isinstance(raw_sede, str) else (raw_sede if isinstance(raw_sede, dict) else {})
        except Exception:
            datos_sede = {'nombre_sede': str(raw_sede or ''), 'direccion': '', 'email': '', 'contacto': ''}

        sedes.append({
            'id': s['id'],
            'id_cliente_empresa': str(s.get('id_cliente_empresa') or ''),
            'cliente_empresa': s.get('cliente_empresa') or '',
            'nombre_sede': datos_sede.get('nombre_sede', ''),
            'direccion': datos_sede.get('direccion', ''),
            'email': datos_sede.get('email', ''),
            'contacto': datos_sede.get('contacto', ''),
            'fecha_registro': s.get('fecha_registro') or ''
        })

    return clientes, sedes


def _consultar_activos_interno(cur, empresa_id, propiedad_f='', cliente_f='', clase_f=''):
    sql = """
        SELECT id, id_empresa, empresa, propiedad, id_cliente_empresa, cliente_empresa,
               clase, ubicacion, UPPER(nombre) AS nombre, codigo_interno,
               tipo_documento_soporte, ruta_documento_pdf, estado_activo,
               DATE_FORMAT(fecha_registro, '%%Y-%%m-%%d %%H:%%i') AS fecha_registro
        FROM activos_cliente_empresa
        WHERE id_empresa = %s
    """
    params = [empresa_id]

    if propiedad_f:
        sql += " AND propiedad = %s"
        params.append(propiedad_f)
    if cliente_f:
        sql += " AND id_cliente_empresa = %s"
        params.append(cliente_f)
    if clase_f:
        sql += " AND clase = %s"
        params.append(clase_f)

    sql += " ORDER BY id DESC, nombre ASC"
    cur.execute(sql, tuple(params))
    return _serializar_lista(cur.fetchall())


def _consultar_pqrs_interno(cur, empresa_id, estado_f='TODOS'):
    sql = """
        SELECT p.id, p.radicado_pqr, p.telefono_whatsapp, p.nombre_reportante, p.tipo_pqr,
               p.propiedad, p.id_cliente_empresa, p.cliente_empresa, p.ubicacion,
               p.id_activo, p.clase_activo, UPPER(p.nombre_activo) AS nombre_activo,
               p.mensaje_bot, p.canal_origen, p.id_tecnico_asignado, p.nombre_tecnico_asignado,
               p.id_orden_maestra, p.estado_pqr,
               DATE_FORMAT(p.fecha_recepcion, '%%Y-%%m-%%d %%H:%%i') AS fecha_recepcion,
               DATE_FORMAT(p.fecha_asignacion, '%%Y-%%m-%%d %%H:%%i') AS fecha_asignacion,
               DATE_FORMAT(p.fecha_cierre, '%%Y-%%m-%%d %%H:%%i') AS fecha_cierre,
               (SELECT MAX(mi.id)
                FROM mantenimiento_inspecciones mi
                WHERE mi.id_empresa = p.id_empresa AND mi.id_pqr = p.id) AS id_inspeccion_reporte
        FROM pqrs_whatsapp_mantenimiento p
        WHERE p.id_empresa = %s
    """
    params = [empresa_id]
    if estado_f and estado_f != 'TODOS':
        sql += " AND p.estado_pqr = %s"
        params.append(estado_f)

    sql += """
        ORDER BY
            CASE p.estado_pqr
                WHEN 'PENDIENTE' THEN 0
                WHEN 'ASIGNADO' THEN 1
                WHEN 'EN_EJECUCION' THEN 2
                ELSE 3
            END ASC,
            p.id DESC
    """
    cur.execute(sql, tuple(params))
    return _serializar_lista(cur.fetchall())


def _consultar_ordenes_costos_interno(cur, empresa_id, propiedad_f='TODAS', estado_f='TODOS'):
    sql = """
        SELECT m.id, m.id_activo, m.id_pqr, p.radicado_pqr,
               m.propiedad, m.id_cliente_empresa, m.cliente_empresa,
               m.clase, m.ubicacion, UPPER(m.nombre) AS nombre,
               m.tipo_intervencion, m.id_tecnico, m.nombre_tecnico,
               m.descripcion_intervencion, m.proveedor_ejecutor,
               m.costo_repuestos, m.costo_mano_obra, m.costo_otros, m.costo_total,
               m.estado,
               DATE_FORMAT(m.fecha_registro, '%%Y-%%m-%%d %%H:%%i') AS fecha_registro,
               DATE_FORMAT(m.fecha_ejecucion, '%%Y-%%m-%%d %%H:%%i') AS fecha_ejecucion,
               (SELECT MAX(mi.id)
                FROM mantenimiento_inspecciones mi
                WHERE mi.id_empresa = m.id_empresa AND mi.id_orden_maestra = m.id) AS id_inspeccion_reporte
        FROM maestra_gestion_activos m
        LEFT JOIN pqrs_whatsapp_mantenimiento p
          ON p.id = m.id_pqr AND p.id_empresa = m.id_empresa
        WHERE m.id_empresa = %s
    """
    params = [empresa_id]

    if propiedad_f and propiedad_f != 'TODAS':
        sql += " AND m.propiedad = %s"
        params.append(propiedad_f)
    if estado_f and estado_f != 'TODOS':
        sql += " AND m.estado = %s"
        params.append(estado_f)

    sql += """
        ORDER BY
            CASE m.estado
                WHEN 'ASIGNADO' THEN 0
                WHEN 'EN_PROCESO' THEN 1
                ELSE 2
            END ASC,
            m.id DESC
    """
    cur.execute(sql, tuple(params))
    return _serializar_lista(cur.fetchall())


# ==============================================================================
# VISTA PRINCIPAL (HUB CONTROLADOR DE MANTENIMIENTO Y ACTIVOS)
# ==============================================================================
@bp_controlador_mantenimiento.route('/B_controlador_mantenimiento.html')
@bp_controlador_mantenimiento.route('/hub_inspecciones_tecnicas_clientes.html')
@login_required_custom
@controlador_mantenimiento_required
def vista_controlador():
    _asegurar_esquema_inspecciones_ctrl()

    usuario = session.get('nombre', 'Controlador')
    empresa = session.get('empresa', 'Empresa')
    nit = _obtener_empresa_id_sesion()
    url_volver = _resolver_url_volver_mantenimiento()
    catalogos = _obtener_catalogos_activos()

    return render_template(
        'B_controlador_mantenimiento.html',
        usuario=usuario,
        nombre=usuario,
        empresa=empresa,
        nit=nit,
        url_volver=url_volver,
        catalogos=catalogos,
        hoy_str=datetime.now().strftime('%Y-%m-%d')
    )


# ==============================================================================
# API 0: RESUMEN DE CONTEXTO, TÉCNICOS (SOLO operador_mantenimiento) Y PULSO VIVO
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/contexto_general', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def contexto_general():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    catalogos = _obtener_catalogos_activos()
    _refrescar_snapshot_lectura()

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        tecnicos = _consultar_tecnicos_operadores_interno(cur, empresa_id)
        contadores = _consultar_contadores_interno(cur, empresa_id)

        bot_cfg = current_app.config.get(f'BQA_WA_BOT_CFG_{empresa_id}', {
            'linea_whatsapp': '',
            'saludo_bot': f"Hola, bienvenido al asistente automático de soporte y mantenimiento de {session.get('empresa', 'nuestra empresa')}."
        })

        mysql.connection.commit()
        return jsonify({
            'status': 'ok',
            'catalogos': catalogos,
            'tecnicos': tecnicos,
            'contadores': contadores,
            'bot_config': bot_cfg
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/controlador/pulso_vivo', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def pulso_vivo_controlador():
    """
    Pulso ultraligero en tiempo real para mantener sincronizados todos los CRUDs,
    selectores, modales, estados de PQRs e informes de campo en la pantalla del
    Controlador sin recargar la página ni saturar MySQL.
    """
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    cache_ctrl = _obtener_cache_pulso_ctrl()
    ahora = time.monotonic()
    if empresa_id in cache_ctrl and (ahora - cache_ctrl[empresa_id].get('ts', 0)) < 2.0:
        return jsonify(cache_ctrl[empresa_id]['payload'])

    _refrescar_snapshot_lectura()
    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            SELECT COUNT(*) AS cnt, COALESCE(MAX(id), 0) AS mx,
                   COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, id_cliente_empresa, cliente_empresa))), 0) AS sig
            FROM clientes_empresa WHERE id_empresa = %s
        """, (empresa_id,))
        r_cli = cur.fetchone() or {}

        cur.execute("""
            SELECT COUNT(*) AS cnt, COALESCE(MAX(id), 0) AS mx,
                   COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, id_cliente_empresa, sede))), 0) AS sig
            FROM sedes_cliente_empresa WHERE id_empresa = %s
        """, (empresa_id,))
        r_sed = cur.fetchone() or {}

        cur.execute("""
            SELECT COUNT(*) AS cnt, COALESCE(MAX(id), 0) AS mx,
                   COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, propiedad, COALESCE(id_cliente_empresa,''), clase, ubicacion, nombre, COALESCE(codigo_interno,''), COALESCE(tipo_documento_soporte,''), COALESCE(ruta_documento_pdf,''), COALESCE(estado_activo,'')))), 0) AS sig
            FROM activos_cliente_empresa WHERE id_empresa = %s
        """, (empresa_id,))
        r_act = cur.fetchone() or {}

        cur.execute("""
            SELECT COUNT(*) AS cnt,
                   COALESCE(SUM(CASE WHEN estado_pqr = 'PENDIENTE' THEN 1 ELSE 0 END), 0) AS pend,
                   COALESCE(MAX(id), 0) AS mx,
                   COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, estado_pqr, COALESCE(id_tecnico_asignado,''), COALESCE(id_orden_maestra,0)))), 0) AS sig
            FROM pqrs_whatsapp_mantenimiento WHERE id_empresa = %s
        """, (empresa_id,))
        r_pqr = cur.fetchone() or {}

        cur.execute("""
            SELECT COUNT(*) AS cnt,
                   COALESCE(SUM(CASE WHEN estado IN ('ASIGNADO', 'EN_PROCESO') THEN 1 ELSE 0 END), 0) AS abiertas,
                   COALESCE(MAX(id), 0) AS mx,
                   COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, estado, costo_total, COALESCE(id_tecnico,''), COALESCE(descripcion_intervencion,'')))), 0) AS sig
            FROM maestra_gestion_activos WHERE id_empresa = %s
        """, (empresa_id,))
        r_ord = cur.fetchone() or {}

        cur.execute("""
            SELECT COUNT(*) AS cnt, COALESCE(MAX(id), 0) AS mx
            FROM mantenimiento_inspecciones WHERE id_empresa = %s
        """, (empresa_id,))
        r_ins = cur.fetchone() or {}

        cur.execute("""
            SELECT COUNT(*) AS cnt,
                   COALESCE(BIT_XOR(CRC32(CONCAT_WS('|', id, nombre, COALESCE(perfil,'')))), 0) AS sig
            FROM usuarios
            WHERE empresa_id = %s
              AND LOWER(TRIM(COALESCE(perfil, ''))) = 'operador_mantenimiento'
        """, (empresa_id,))
        r_tec = cur.fetchone() or {}

        mysql.connection.commit()

        payload = {
            'status': 'ok',
            'versiones': {
                'clientes_sedes': f"{int(r_cli.get('cnt') or 0)}:{int(r_cli.get('mx') or 0)}:{int(r_cli.get('sig') or 0)}|{int(r_sed.get('cnt') or 0)}:{int(r_sed.get('mx') or 0)}:{int(r_sed.get('sig') or 0)}|{int(r_act.get('cnt') or 0)}",
                'activos': f"{int(r_act.get('cnt') or 0)}:{int(r_act.get('mx') or 0)}:{int(r_act.get('sig') or 0)}",
                'pqrs': f"{int(r_pqr.get('cnt') or 0)}:{int(r_pqr.get('pend') or 0)}:{int(r_pqr.get('mx') or 0)}:{int(r_pqr.get('sig') or 0)}:{int(r_ins.get('mx') or 0)}",
                'ordenes': f"{int(r_ord.get('cnt') or 0)}:{int(r_ord.get('abiertas') or 0)}:{int(r_ord.get('mx') or 0)}:{int(r_ord.get('sig') or 0)}:{int(r_ins.get('mx') or 0)}",
                'inspecciones': f"{int(r_ins.get('cnt') or 0)}:{int(r_ins.get('mx') or 0)}",
                'tecnicos': f"{int(r_tec.get('cnt') or 0)}:{int(r_tec.get('sig') or 0)}"
            },
            'contadores': {
                'total_clientes': int(r_cli.get('cnt') or 0),
                'total_activos': int(r_act.get('cnt') or 0),
                'pqrs_pendientes': int(r_pqr.get('pend') or 0),
                'ordenes_abiertas': int(r_ord.get('abiertas') or 0)
            }
        }
        cache_ctrl[empresa_id] = {'ts': ahora, 'payload': payload}
        return jsonify(payload)
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# SECCIÓN 1: CRUD DE CLIENTES Y SEDES (clientes_empresa + sedes_cliente_empresa)
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/clientes_y_sedes', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def listar_clientes_y_sedes():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    _refrescar_snapshot_lectura()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
        contadores = _consultar_contadores_interno(cur, empresa_id)
        mysql.connection.commit()
        return jsonify({
            'status': 'ok',
            'clientes': clientes,
            'sedes': sedes,
            'contadores': contadores
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/clientes/guardar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def guardar_cliente_empresa():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_registro = str(data.get('id') or '').strip()
    id_cliente_nit = str(data.get('id_cliente_empresa') or '').strip()
    nombre_cliente = str(data.get('cliente_empresa') or '').strip()

    if not id_cliente_nit or not nombre_cliente:
        return jsonify({'error': 'El NIT/ID del cliente y el nombre o razón social son obligatorios.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            es_creacion = False
            if id_registro.isdigit():
                id_num = int(id_registro)
                cur.execute("""
                    SELECT id, id_cliente_empresa, cliente_empresa
                    FROM clientes_empresa
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (id_num, empresa_id))
                actual = cur.fetchone()
                if not actual:
                    mysql.connection.rollback()
                    return jsonify({'error': 'El cliente no existe o no pertenece a su empresa.'}), 404

                cur.execute("""
                    SELECT id FROM clientes_empresa
                    WHERE id_empresa = %s AND id_cliente_empresa = %s AND id != %s
                    LIMIT 1 FOR UPDATE
                """, (empresa_id, id_cliente_nit, id_num))
                if cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify({'error': f'Ya existe otro cliente registrado con el NIT/ID {id_cliente_nit}.'}), 400

                cur.execute("""
                    UPDATE clientes_empresa
                    SET id_cliente_empresa = %s, cliente_empresa = %s, empresa = %s
                    WHERE id = %s AND id_empresa = %s
                """, (id_cliente_nit, nombre_cliente, ctx_aud['empresa'], id_num, empresa_id))

                old_nit = actual['id_cliente_empresa']
                cur.execute("""
                    UPDATE sedes_cliente_empresa
                    SET id_cliente_empresa = %s, cliente_empresa = %s
                    WHERE id_empresa = %s AND id_cliente_empresa = %s
                """, (id_cliente_nit, nombre_cliente, empresa_id, old_nit))

                cur.execute("""
                    UPDATE activos_cliente_empresa
                    SET id_cliente_empresa = %s, cliente_empresa = %s
                    WHERE id_empresa = %s AND id_cliente_empresa = %s
                """, (id_cliente_nit, nombre_cliente, empresa_id, old_nit))

                cur.execute("""
                    UPDATE maestra_gestion_activos
                    SET id_cliente_empresa = %s, cliente_empresa = %s
                    WHERE id_empresa = %s AND id_cliente_empresa = %s
                """, (id_cliente_nit, nombre_cliente, empresa_id, old_nit))

                _registrar_auditoria_bqa(cur, ctx_aud, 'EDITAR_CLIENTE_MANTENIMIENTO', {
                    'id': id_num,
                    'anterior': actual,
                    'nuevo': {'id_cliente_empresa': id_cliente_nit, 'cliente_empresa': nombre_cliente}
                })
                mensaje = 'Cliente actualizado correctamente.'
            else:
                es_creacion = True
                cur.execute("""
                    SELECT id FROM clientes_empresa
                    WHERE id_empresa = %s AND id_cliente_empresa = %s
                    LIMIT 1 FOR UPDATE
                """, (empresa_id, id_cliente_nit))
                if cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify({'error': f'El cliente con NIT/ID {id_cliente_nit} ya está registrado en su empresa.'}), 400

                cur.execute("""
                    INSERT INTO clientes_empresa (empresa, id_empresa, cliente_empresa, id_cliente_empresa)
                    VALUES (%s, %s, %s, %s)
                """, (ctx_aud['empresa'], empresa_id, nombre_cliente, id_cliente_nit))
                nuevo_id = cur.lastrowid

                _registrar_auditoria_bqa(cur, ctx_aud, 'CREAR_CLIENTE_MANTENIMIENTO', {
                    'id': nuevo_id,
                    'id_cliente_empresa': id_cliente_nit,
                    'cliente_empresa': nombre_cliente
                })
                mensaje = 'Cliente registrado correctamente.'

            mysql.connection.commit()
            _invalidar_pulso_controlador(empresa_id)

            clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
            activos = _consultar_activos_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': mensaje,
                'es_creacion': es_creacion,
                'id_cliente_empresa': id_cliente_nit,
                'clientes': clientes,
                'sedes': sedes,
                'activos': activos,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al guardar cliente: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/clientes/eliminar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def eliminar_cliente_empresa():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_raw = str(data.get('id') or '').strip()
    if not id_raw.isdigit():
        return jsonify({'error': 'ID de cliente inválido.'}), 400

    id_cliente_pk = int(id_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id, id_cliente_empresa, cliente_empresa
                FROM clientes_empresa
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_cliente_pk, empresa_id))
            cli_row = cur.fetchone()
            if not cli_row:
                mysql.connection.rollback()
                return jsonify({'error': 'El cliente no existe o no pertenece a su empresa.'}), 404

            cur.execute("""
                SELECT COUNT(*) AS total FROM activos_cliente_empresa
                WHERE id_empresa = %s AND id_cliente_empresa = %s
            """, (empresa_id, cli_row['id_cliente_empresa']))
            total_act = int((cur.fetchone() or {}).get('total') or 0)
            if total_act > 0:
                mysql.connection.rollback()
                return jsonify({
                    'error': f'No se puede eliminar el cliente "{cli_row["cliente_empresa"]}" porque tiene {total_act} activo(s) vinculado(s).'
                }), 400

            cur.execute("""
                DELETE FROM sedes_cliente_empresa
                WHERE id_empresa = %s AND id_cliente_empresa = %s
            """, (empresa_id, cli_row['id_cliente_empresa']))

            cur.execute(
                "DELETE FROM clientes_empresa WHERE id = %s AND id_empresa = %s",
                (id_cliente_pk, empresa_id)
            )

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_CLIENTE_MANTENIMIENTO', {
                'id': id_cliente_pk,
                'id_cliente_empresa': cli_row['id_cliente_empresa'],
                'cliente_empresa': cli_row['cliente_empresa']
            })

            mysql.connection.commit()
            _invalidar_pulso_controlador(empresa_id)

            clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': 'Cliente y sus sedes asociados fueron eliminados.',
                'clientes': clientes,
                'sedes': sedes,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al eliminar cliente: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/sedes/guardar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def guardar_sede_cliente():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_sede_raw = str(data.get('id') or '').strip()
    id_cliente_nit = str(data.get('id_cliente_empresa') or '').strip()
    nombre_sede = str(data.get('nombre_sede') or '').strip()
    direccion = str(data.get('direccion') or '').strip()
    email = str(data.get('email') or '').strip()
    contacto = str(data.get('contacto') or '').strip()

    if not id_cliente_nit or not nombre_sede or not direccion:
        return jsonify({'error': 'Cliente, nombre de la sede y dirección son obligatorios.'}), 400

    objeto_sede_json = json.dumps({
        'nombre_sede': nombre_sede,
        'direccion': direccion,
        'email': email,
        'contacto': contacto
    }, ensure_ascii=False)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id_cliente_empresa, cliente_empresa
                FROM clientes_empresa
                WHERE id_empresa = %s AND id_cliente_empresa = %s
                LIMIT 1 FOR UPDATE
            """, (empresa_id, id_cliente_nit))
            cli_row = cur.fetchone()
            if not cli_row:
                mysql.connection.rollback()
                return jsonify({'error': 'El cliente seleccionado no pertenece a su empresa.'}), 404

            es_creacion = False
            if id_sede_raw.isdigit():
                id_sede = int(id_sede_raw)
                cur.execute("""
                    SELECT id, sede FROM sedes_cliente_empresa
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (id_sede, empresa_id))
                sede_prev = cur.fetchone()
                if not sede_prev:
                    mysql.connection.rollback()
                    return jsonify({'error': 'La sede indicada no existe en su empresa.'}), 404

                cur.execute("""
                    UPDATE sedes_cliente_empresa
                    SET id_cliente_empresa = %s,
                        cliente_empresa = %s,
                        sede = %s
                    WHERE id = %s AND id_empresa = %s
                """, (cli_row['id_cliente_empresa'], cli_row['cliente_empresa'], objeto_sede_json, id_sede, empresa_id))

                _registrar_auditoria_bqa(cur, ctx_aud, 'EDITAR_SEDE_CLIENTE_EMPRESA', {
                    'id_sede': id_sede,
                    'id_cliente_empresa': cli_row['id_cliente_empresa'],
                    'cliente_empresa': cli_row['cliente_empresa'],
                    'sede': json.loads(objeto_sede_json)
                })
                msg = 'Sede actualizada exitosamente.'
            else:
                es_creacion = True
                cur.execute("""
                    INSERT INTO sedes_cliente_empresa
                    (id_empresa, empresa, id_cliente_empresa, cliente_empresa, sede)
                    VALUES (%s, %s, %s, %s, %s)
                """, (empresa_id, ctx_aud['empresa'], cli_row['id_cliente_empresa'], cli_row['cliente_empresa'], objeto_sede_json))
                nuevo_id_sede = cur.lastrowid

                _registrar_auditoria_bqa(cur, ctx_aud, 'CREAR_SEDE_CLIENTE_EMPRESA', {
                    'id_sede': nuevo_id_sede,
                    'id_cliente_empresa': cli_row['id_cliente_empresa'],
                    'cliente_empresa': cli_row['cliente_empresa'],
                    'sede': json.loads(objeto_sede_json)
                })
                msg = 'Sede registrada exitosamente.'

            mysql.connection.commit()
            _invalidar_pulso_controlador(empresa_id)

            clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': msg,
                'es_creacion': es_creacion,
                'clientes': clientes,
                'sedes': sedes,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al guardar sede: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/sedes/eliminar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def eliminar_sede_cliente():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_sede_raw = str(data.get('id') or '').strip()
    if not id_sede_raw.isdigit():
        return jsonify({'error': 'ID de sede inválido.'}), 400

    id_sede = int(id_sede_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id, cliente_empresa, sede
                FROM sedes_cliente_empresa
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_sede, empresa_id))
            row_s = cur.fetchone()
            if not row_s:
                mysql.connection.rollback()
                return jsonify({'error': 'Sede no encontrada en su empresa.'}), 404

            cur.execute(
                "DELETE FROM sedes_cliente_empresa WHERE id = %s AND id_empresa = %s",
                (id_sede, empresa_id)
            )

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_SEDE_CLIENTE_EMPRESA', {
                'id_sede': id_sede,
                'cliente_empresa': row_s['cliente_empresa'],
                'sede_eliminada': row_s['sede']
            })

            mysql.connection.commit()
            _invalidar_pulso_controlador(empresa_id)

            clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': 'Sede eliminada correctamente.',
                'clientes': clientes,
                'sedes': sedes,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al eliminar sede: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


# ==============================================================================
# SECCIÓN 2: CRUD DE ACTIVOS Y SOPORTE DOCUMENTAL EXCLUSIVO EN PDF
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/activos', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def listar_activos_empresa():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    propiedad_f = str(request.args.get('propiedad') or '').strip().upper()
    cliente_f = str(request.args.get('id_cliente_empresa') or '').strip()
    clase_f = str(request.args.get('clase') or '').strip().upper()

    _refrescar_snapshot_lectura()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        activos = _consultar_activos_interno(cur, empresa_id, propiedad_f, cliente_f, clase_f)
        contadores = _consultar_contadores_interno(cur, empresa_id)
        mysql.connection.commit()
        return jsonify({'status': 'ok', 'activos': activos, 'contadores': contadores})
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/activos/guardar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def guardar_activo_empresa():
    _asegurar_esquema_inspecciones_ctrl()

    if request.is_json:
        data = request.get_json(silent=True) or {}
    else:
        data = request.form.to_dict(flat=True)

    archivo_pdf = request.files.get('documento_pdf')
    pdf_bytes, error_pdf = _validar_archivo_pdf_entrante(archivo_pdf)
    if error_pdf:
        return jsonify({'error': error_pdf}), 400

    id_activo_raw = str(data.get('id') or '').strip()
    propiedad = _normalizar_propiedad(data.get('propiedad'))
    clase = _normalizar_clase_activo(data.get('clase'))
    ubicacion = str(data.get('ubicacion') or '').strip()
    nombre_mayus = str(data.get('nombre') or '').strip().upper()
    codigo_interno = str(data.get('codigo_interno') or '').strip().upper() or None
    estado_activo = str(data.get('estado_activo') or 'ACTIVO').strip().upper()
    id_cliente_nit = str(data.get('id_cliente_empresa') or '').strip()
    tipo_doc_norm = _normalizar_tipo_documento_soporte(data.get('tipo_documento_soporte'))
    eliminar_pdf_flag = str(data.get('eliminar_documento_pdf') or '0').strip() == '1'

    if tipo_doc_norm == '__INVALIDO__':
        return jsonify({
            'error': 'Seleccione un tipo de soporte válido: CONTRATO DE COMODATO, CONTRATO DE ALQUILER o FACTURA DE COMPRA.'
        }), 400

    if estado_activo not in ('ACTIVO', 'INACTIVO'):
        estado_activo = 'ACTIVO'

    if not propiedad:
        return jsonify({'error': 'Seleccione un tipo de propiedad válido (PROPIO, TERCEROS o PROPIO EN COMODATO).'}), 400
    if not clase:
        return jsonify({'error': 'Seleccione una clase de activo válida.'}), 400
    if not ubicacion or not nombre_mayus:
        return jsonify({'error': 'La ubicación y el nombre del activo son obligatorios.'}), 400

    if propiedad in ('TERCEROS', 'PROPIO EN COMODATO') and not id_cliente_nit:
        return jsonify({'error': 'Para activos de TERCEROS o PROPIO EN COMODATO es obligatorio seleccionar el cliente.'}), 400

    if not id_activo_raw.isdigit() and tipo_doc_norm and pdf_bytes is None:
        return jsonify({
            'error': f'Seleccionó "{tipo_doc_norm}", pero no adjuntó el archivo en formato PDF.'
        }), 400

    for intento in range(3):
        cur = None
        commit_exitoso = False
        ruta_nueva_escrita_abs = None
        ruta_anterior_eliminar = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cliente_nombre_db = None
            id_cliente_guardar = None

            if propiedad in ('TERCEROS', 'PROPIO EN COMODATO'):
                cur.execute("""
                    SELECT id_cliente_empresa, cliente_empresa
                    FROM clientes_empresa
                    WHERE id_empresa = %s AND id_cliente_empresa = %s
                    LIMIT 1 FOR UPDATE
                """, (empresa_id, id_cliente_nit))
                row_cli = cur.fetchone()
                if not row_cli:
                    mysql.connection.rollback()
                    return jsonify({'error': 'El cliente seleccionado no está registrado en su empresa.'}), 404
                id_cliente_guardar = row_cli['id_cliente_empresa']
                cliente_nombre_db = row_cli['cliente_empresa']

            if id_activo_raw.isdigit():
                id_act = int(id_activo_raw)
                cur.execute("""
                    SELECT id, nombre, tipo_documento_soporte, ruta_documento_pdf
                    FROM activos_cliente_empresa
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (id_act, empresa_id))
                prev_act = cur.fetchone()
                if not prev_act:
                    mysql.connection.rollback()
                    return jsonify({'error': 'El activo indicado no existe en su empresa.'}), 404

                ruta_previa = prev_act.get('ruta_documento_pdf')
                tipo_previo = prev_act.get('tipo_documento_soporte')

                if pdf_bytes is not None:
                    tipo_doc_guardar = tipo_doc_norm or tipo_previo or _inferir_tipo_documento_por_propiedad(propiedad)
                    ruta_doc_guardar, ruta_nueva_escrita_abs = _guardar_pdf_soporte_activo(pdf_bytes, empresa_id, id_act)
                    if ruta_previa and ruta_previa != ruta_doc_guardar:
                        ruta_anterior_eliminar = ruta_previa
                elif eliminar_pdf_flag:
                    tipo_doc_guardar = None
                    ruta_doc_guardar = None
                    if ruta_previa:
                        ruta_anterior_eliminar = ruta_previa
                else:
                    if ruta_previa:
                        ruta_doc_guardar = ruta_previa
                        tipo_doc_guardar = tipo_doc_norm or tipo_previo
                    else:
                        if tipo_doc_norm:
                            mysql.connection.rollback()
                            return jsonify({
                                'error': f'Seleccionó "{tipo_doc_norm}", pero el activo aún no tiene un PDF cargado. Adjunte el archivo PDF.'
                            }), 400
                        ruta_doc_guardar = None
                        tipo_doc_guardar = None

                cur.execute("""
                    UPDATE activos_cliente_empresa
                    SET propiedad = %s,
                        id_cliente_empresa = %s,
                        cliente_empresa = %s,
                        clase = %s,
                        ubicacion = %s,
                        nombre = %s,
                        codigo_interno = %s,
                        tipo_documento_soporte = %s,
                        ruta_documento_pdf = %s,
                        estado_activo = %s
                    WHERE id = %s AND id_empresa = %s
                """, (
                    propiedad, id_cliente_guardar, cliente_nombre_db,
                    clase, ubicacion, nombre_mayus, codigo_interno,
                    tipo_doc_guardar, ruta_doc_guardar,
                    estado_activo, id_act, empresa_id
                ))

                cur.execute("""
                    UPDATE maestra_gestion_activos
                    SET propiedad = %s,
                        id_cliente_empresa = %s,
                        cliente_empresa = %s,
                        clase = %s,
                        ubicacion = %s,
                        nombre = %s
                    WHERE id_empresa = %s AND id_activo = %s AND estado != 'EJECUTADO'
                """, (
                    propiedad, id_cliente_guardar, cliente_nombre_db,
                    clase, ubicacion, nombre_mayus, empresa_id, id_act
                ))

                _registrar_auditoria_bqa(cur, ctx_aud, 'EDITAR_ACTIVO_EMPRESA', {
                    'id_activo': id_act,
                    'propiedad': propiedad,
                    'id_cliente_empresa': id_cliente_guardar,
                    'cliente_empresa': cliente_nombre_db,
                    'clase': clase,
                    'ubicacion': ubicacion,
                    'nombre': nombre_mayus,
                    'tipo_documento_soporte': tipo_doc_guardar,
                    'ruta_documento_pdf': ruta_doc_guardar
                })
                msg = f'Activo "{nombre_mayus}" actualizado correctamente.'
            else:
                cur.execute("""
                    INSERT INTO activos_cliente_empresa (
                        id_empresa, empresa, propiedad, id_cliente_empresa, cliente_empresa,
                        clase, ubicacion, nombre, codigo_interno,
                        tipo_documento_soporte, ruta_documento_pdf, estado_activo
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, %s)
                """, (
                    empresa_id, ctx_aud['empresa'], propiedad, id_cliente_guardar, cliente_nombre_db,
                    clase, ubicacion, nombre_mayus, codigo_interno, estado_activo
                ))
                nuevo_id_act = cur.lastrowid

                tipo_doc_guardar = None
                ruta_doc_guardar = None
                if pdf_bytes is not None:
                    tipo_doc_guardar = tipo_doc_norm or _inferir_tipo_documento_por_propiedad(propiedad)
                    ruta_doc_guardar, ruta_nueva_escrita_abs = _guardar_pdf_soporte_activo(
                        pdf_bytes, empresa_id, nuevo_id_act
                    )
                    cur.execute("""
                        UPDATE activos_cliente_empresa
                        SET tipo_documento_soporte = %s,
                            ruta_documento_pdf = %s
                        WHERE id = %s AND id_empresa = %s
                    """, (tipo_doc_guardar, ruta_doc_guardar, nuevo_id_act, empresa_id))

                _registrar_auditoria_bqa(cur, ctx_aud, 'CREAR_ACTIVO_EMPRESA', {
                    'id_activo': nuevo_id_act,
                    'propiedad': propiedad,
                    'id_cliente_empresa': id_cliente_guardar,
                    'cliente_empresa': cliente_nombre_db,
                    'clase': clase,
                    'ubicacion': ubicacion,
                    'nombre': nombre_mayus,
                    'tipo_documento_soporte': tipo_doc_guardar,
                    'ruta_documento_pdf': ruta_doc_guardar
                })
                msg = (
                    f'Activo "{nombre_mayus}" registrado correctamente con su {tipo_doc_guardar} en PDF.'
                    if ruta_doc_guardar
                    else f'Activo "{nombre_mayus}" registrado correctamente.'
                )

            mysql.connection.commit()
            commit_exitoso = True

            if ruta_anterior_eliminar:
                _eliminar_archivo_soporte_activo(ruta_anterior_eliminar, empresa_id)

            _invalidar_pulso_controlador(empresa_id)

            activos = _consultar_activos_interno(cur, empresa_id)
            clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
            ordenes = _consultar_ordenes_costos_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': msg,
                'activos': activos,
                'clientes': clientes,
                'sedes': sedes,
                'ordenes': ordenes,
                'contadores': contadores
            })

        except Exception as e:
            if cur and not commit_exitoso:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if not commit_exitoso and ruta_nueva_escrita_abs and os.path.isfile(ruta_nueva_escrita_abs):
                try:
                    os.remove(ruta_nueva_escrita_abs)
                except Exception:
                    pass
            if not commit_exitoso and ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al guardar activo: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/activos/documento_pdf/<int:id_activo>', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def consultar_documento_pdf_activo(id_activo):
    """
    Sirve de forma segura y multi-tenant el PDF almacenado de un activo
    (Contrato de Comodato, Contrato de Alquiler o Factura de Compra).
    """
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    _refrescar_snapshot_lectura()
    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT id, UPPER(nombre) AS nombre, codigo_interno,
                   tipo_documento_soporte, ruta_documento_pdf
            FROM activos_cliente_empresa
            WHERE id = %s AND id_empresa = %s
            LIMIT 1
        """, (id_activo, empresa_id))
        act_row = cur.fetchone()
        mysql.connection.commit()

        if not act_row:
            return jsonify({'error': 'Activo no encontrado o no pertenece a su empresa.'}), 404

        ruta_relativa_db = str(act_row.get('ruta_documento_pdf') or '').strip()
        if not ruta_relativa_db:
            return jsonify({'error': 'Este activo no registra documento PDF almacenado.'}), 404

        ruta_abs = _resolver_archivo_soporte_activo(ruta_relativa_db, empresa_id)
        if not ruta_abs:
            return jsonify({
                'error': f'No se encontró el archivo físico en la ruta registrada ({ruta_relativa_db}).'
            }), 404

        forzar_descarga = str(request.args.get('descargar') or '0').strip() == '1'
        prefijo_doc = secure_filename(
            str(act_row.get('tipo_documento_soporte') or 'SOPORTE_ACTIVO').replace(' ', '_')
        ) or 'SOPORTE_ACTIVO'
        cod_ref = secure_filename(
            str(act_row.get('codigo_interno') or f"ACT_{act_row['id']}")
        ) or f"ACT_{act_row['id']}"
        nombre_descarga = f"{prefijo_doc}_{cod_ref}.pdf"

        return send_file(
            ruta_abs,
            mimetype='application/pdf',
            as_attachment=forzar_descarga,
            download_name=nombre_descarga
        )
    except Exception as e:
        return jsonify({'error': f'Error al consultar el documento PDF del activo: {str(e)}'}), 500
    finally:
        if cur:
            cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/activos/eliminar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def eliminar_activo_empresa():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_act_raw = str(data.get('id') or '').strip()
    if not id_act_raw.isdigit():
        return jsonify({'error': 'ID de activo inválido.'}), 400

    id_act = int(id_act_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id, nombre, propiedad, cliente_empresa,
                       tipo_documento_soporte, ruta_documento_pdf
                FROM activos_cliente_empresa
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_act, empresa_id))
            row_a = cur.fetchone()
            if not row_a:
                mysql.connection.rollback()
                return jsonify({'error': 'Activo no encontrado en su empresa.'}), 404

            cur.execute("""
                SELECT COUNT(*) AS total FROM maestra_gestion_activos
                WHERE id_empresa = %s AND id_activo = %s
            """, (empresa_id, id_act))
            usos = int((cur.fetchone() or {}).get('total') or 0)
            if usos > 0:
                mysql.connection.rollback()
                return jsonify({
                    'error': f'El activo "{row_a["nombre"]}" posee {usos} intervención(es) histórica(s) en la maestra. Cámbielo a estado INACTIVO para conservar la trazabilidad de costos.'
                }), 400

            ruta_pdf_borrar = row_a.get('ruta_documento_pdf')

            cur.execute(
                "DELETE FROM activos_cliente_empresa WHERE id = %s AND id_empresa = %s",
                (id_act, empresa_id)
            )

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_ACTIVO_EMPRESA', {
                'id_activo': id_act,
                'nombre': row_a['nombre'],
                'propiedad': row_a['propiedad'],
                'cliente_empresa': row_a.get('cliente_empresa'),
                'tipo_documento_soporte': row_a.get('tipo_documento_soporte'),
                'ruta_documento_pdf': ruta_pdf_borrar
            })

            mysql.connection.commit()

            if ruta_pdf_borrar:
                _eliminar_archivo_soporte_activo(ruta_pdf_borrar, empresa_id)

            _invalidar_pulso_controlador(empresa_id)

            activos = _consultar_activos_interno(cur, empresa_id)
            clientes, sedes = _consultar_clientes_y_sedes_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': f'Activo "{row_a["nombre"]}" eliminado correctamente.',
                'activos': activos,
                'clientes': clientes,
                'sedes': sedes,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al eliminar activo: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


# ==============================================================================
# SECCIÓN 3: RECEPCIÓN VÍA WHATSAPP DE PQRS (BOT CONVERSACIONAL Y BANDEJA)
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/pqrs', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def listar_pqrs_whatsapp():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    estado_f = str(request.args.get('estado_pqr') or '').strip().upper()
    _refrescar_snapshot_lectura()

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        pqrs = _consultar_pqrs_interno(cur, empresa_id, estado_f or 'TODOS')
        contadores = _consultar_contadores_interno(cur, empresa_id)
        mysql.connection.commit()
        return jsonify({'status': 'ok', 'pqrs': pqrs, 'contadores': contadores})
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/pqrs/configurar_bot', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def configurar_bot_whatsapp():
    data = request.get_json(silent=True) or {}
    linea = ''.join(ch for ch in str(data.get('linea_whatsapp') or '') if ch.isdigit())
    saludo = str(data.get('saludo_bot') or '').strip()

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        ctx_aud = _obtener_contexto_auditoria(cur)
        empresa_id = ctx_aud['empresa_id']
        if not empresa_id:
            mysql.connection.rollback()
            return jsonify({'error': 'Sesión de empresa inválida.'}), 401

        cfg_bot = {
            'linea_whatsapp': linea,
            'saludo_bot': saludo or f"Hola, soy el Bot de Mantenimiento de {ctx_aud['empresa']}."
        }
        current_app.config[f'BQA_WA_BOT_CFG_{empresa_id}'] = cfg_bot

        _registrar_auditoria_bqa(cur, ctx_aud, 'CONFIGURAR_BOT_WHATSAPP_PQRS', cfg_bot)
        mysql.connection.commit()
        return jsonify({'status': 'ok', 'message': 'Parámetros del Bot WhatsApp actualizados.', 'bot_config': cfg_bot})
    except Exception as e:
        mysql.connection.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/pqrs/registrar_bot', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def registrar_pqr_bot_whatsapp():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    telefono = ''.join(ch for ch in str(data.get('telefono_whatsapp') or '') if ch.isdigit() or ch == '+')
    nombre_rep = str(data.get('nombre_reportante') or '').strip()
    tipo_pqr = str(data.get('tipo_pqr') or 'SOLICITUD_MANTENIMIENTO').strip().upper()
    id_activo_raw = str(data.get('id_activo') or '').strip()
    mensaje_bot = str(data.get('mensaje_bot') or '').strip()

    if tipo_pqr not in ('PETICION', 'QUEJA', 'RECLAMO', 'SOLICITUD_MANTENIMIENTO'):
        tipo_pqr = 'SOLICITUD_MANTENIMIENTO'

    if not telefono or not nombre_rep or not mensaje_bot:
        return jsonify({'error': 'El teléfono WhatsApp, el nombre del reportante y el detalle del PQR son obligatorios.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            if id_activo_raw.isdigit():
                cur.execute("""
                    SELECT id, propiedad, id_cliente_empresa, cliente_empresa, clase, ubicacion, UPPER(nombre) AS nombre
                    FROM activos_cliente_empresa
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (int(id_activo_raw), empresa_id))
                act = cur.fetchone()
                if not act:
                    mysql.connection.rollback()
                    return jsonify({'error': 'El activo seleccionado no pertenece a su empresa.'}), 404

                id_act = act['id']
                propiedad = act['propiedad']
                id_cli = act.get('id_cliente_empresa')
                nom_cli = act.get('cliente_empresa')
                clase_act = act['clase']
                ubicacion = act['ubicacion']
                nombre_act = act['nombre']
            else:
                id_act = None
                propiedad = _normalizar_propiedad(data.get('propiedad')) or 'TERCEROS'
                id_cli = str(data.get('id_cliente_empresa') or '').strip() or None
                nom_cli = None
                if id_cli:
                    cur.execute("""
                        SELECT cliente_empresa FROM clientes_empresa
                        WHERE id_empresa = %s AND id_cliente_empresa = %s LIMIT 1
                    """, (empresa_id, id_cli))
                    r_c = cur.fetchone()
                    nom_cli = r_c['cliente_empresa'] if r_c else None
                clase_act = _normalizar_clase_activo(data.get('clase_activo')) or 'EQUIPO'
                ubicacion = str(data.get('ubicacion') or 'Sede Reportada vía Bot').strip()
                nombre_act = str(data.get('nombre_activo') or '').strip().upper()
                if not nombre_act:
                    mysql.connection.rollback()
                    return jsonify({'error': 'Seleccione el activo afectado o indique su nombre en mayúsculas.'}), 400

            radicado = f"PQR-WA-{datetime.now().strftime('%Y%m%d')}-{random.randint(1000, 9999)}"
            cur.execute("""
                SELECT id FROM pqrs_whatsapp_mantenimiento
                WHERE id_empresa = %s AND radicado_pqr = %s
                LIMIT 1 FOR UPDATE
            """, (empresa_id, radicado))
            if cur.fetchone():
                radicado = f"PQR-WA-{datetime.now().strftime('%Y%m%d')}-{random.randint(10000, 99999)}"

            cur.execute("""
                INSERT INTO pqrs_whatsapp_mantenimiento (
                    id_empresa, empresa, radicado_pqr, telefono_whatsapp, nombre_reportante,
                    tipo_pqr, propiedad, id_cliente_empresa, cliente_empresa, ubicacion,
                    id_activo, clase_activo, nombre_activo, mensaje_bot, canal_origen, estado_pqr
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'WHATSAPP_BOT', 'PENDIENTE')
            """, (
                empresa_id, ctx_aud['empresa'], radicado, telefono, nombre_rep,
                tipo_pqr, propiedad, id_cli, nom_cli, ubicacion,
                id_act, clase_act, nombre_act, mensaje_bot
            ))
            id_pqr_nuevo = cur.lastrowid

            _registrar_auditoria_bqa(cur, ctx_aud, 'RECEPCION_PQR_BOT_WHATSAPP', {
                'id_pqr': id_pqr_nuevo,
                'radicado_pqr': radicado,
                'telefono_whatsapp': telefono,
                'propiedad': propiedad,
                'cliente_empresa': nom_cli,
                'nombre_activo': nombre_act
            })

            mysql.connection.commit()
            _invalidar_pulso_controlador(empresa_id)

            pqrs = _consultar_pqrs_interno(cur, empresa_id, 'TODOS')
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            respuesta_bot = (
                f"✅ *{ctx_aud['empresa']} - Bot Mantenimiento*\n"
                f"Hola {nombre_rep}, hemos registrado su solicitud con radicado *{radicado}* "
                f"para el activo *{nombre_act}* ({ubicacion}). En breve le notificaremos el técnico asignado."
            )
            return jsonify({
                'status': 'ok',
                'message': f'PQR recibido y radicado exitosamente con código {radicado}.',
                'radicado_pqr': radicado,
                'respuesta_bot': respuesta_bot,
                'pqrs': pqrs,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al radicar PQR de WhatsApp: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/pqrs/eliminar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def eliminar_pqr_whatsapp():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_pqr_raw = str(data.get('id') or '').strip()
    if not id_pqr_raw.isdigit():
        return jsonify({'error': 'ID de PQR inválido.'}), 400

    id_pqr = int(id_pqr_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id, radicado_pqr, estado_pqr, id_orden_maestra
                FROM pqrs_whatsapp_mantenimiento
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_pqr, empresa_id))
            row_p = cur.fetchone()
            if not row_p:
                mysql.connection.rollback()
                return jsonify({'error': 'El PQR seleccionado no existe en su empresa.'}), 404

            if row_p.get('id_orden_maestra'):
                mysql.connection.rollback()
                return jsonify({'error': 'No se puede eliminar un PQR que ya generó orden en la Maestra de Gestión de Activos.'}), 400

            cur.execute(
                "DELETE FROM pqrs_whatsapp_mantenimiento WHERE id = %s AND id_empresa = %s",
                (id_pqr, empresa_id)
            )

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_PQR_WHATSAPP', {
                'id_pqr': id_pqr,
                'radicado_pqr': row_p['radicado_pqr']
            })

            mysql.connection.commit()
            _invalidar_pulso_controlador(empresa_id)

            pqrs = _consultar_pqrs_interno(cur, empresa_id, 'TODOS')
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': f'Radicado {row_p["radicado_pqr"]} eliminado.',
                'pqrs': pqrs,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al eliminar PQR: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


# ==============================================================================
# SECCIÓN 4: ASIGNAR TÉCNICO AL PQR Y CREACIÓN DIRECTA EN maestra_gestion_activos
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/pqrs/asignar_tecnico', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def asignar_tecnico_a_pqr():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_pqr_raw = str(data.get('id_pqr') or '').strip()
    id_tecnico = str(data.get('id_tecnico') or '').strip()
    tipo_intervencion = str(data.get('tipo_intervencion') or 'CORRECTIVA').strip().upper()
    notas_asignacion = str(data.get('descripcion_intervencion') or '').strip()

    if not id_pqr_raw.isdigit():
        return jsonify({'error': 'Seleccione un radicado PQR válido para asignar.'}), 400
    if not id_tecnico:
        return jsonify({'error': 'Seleccione un técnico responsable con perfil operador_mantenimiento.'}), 400

    if tipo_intervencion not in ('CORRECTIVA', 'PREVENTIVA'):
        tipo_intervencion = 'CORRECTIVA'

    id_pqr = int(id_pqr_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT * FROM pqrs_whatsapp_mantenimiento
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_pqr, empresa_id))
            pqr_row = cur.fetchone()
            if not pqr_row:
                mysql.connection.rollback()
                return jsonify({'error': 'El PQR indicado no existe en su empresa.'}), 404

            prev_id_tec = str(pqr_row.get('id_tecnico_asignado') or '').strip()

            cur.execute("""
                SELECT id, nombre, perfil
                FROM usuarios
                WHERE id = %s
                  AND empresa_id = %s
                  AND LOWER(TRIM(COALESCE(perfil, ''))) = 'operador_mantenimiento'
                LIMIT 1
            """, (id_tecnico, empresa_id))
            usr_tec = cur.fetchone()
            if not usr_tec:
                mysql.connection.rollback()
                return jsonify({
                    'error': 'El técnico seleccionado no pertenece a su empresa o no tiene el perfil operador_mantenimiento.'
                }), 400

            id_tec_guardar = str(usr_tec['id'])
            nom_tec_guardar = usr_tec['nombre']

            clase_orden = _normalizar_clase_activo(pqr_row.get('clase_activo')) or 'EQUIPO'
            nombre_act_mayus = str(pqr_row['nombre_activo']).strip().upper()
            desc_final = (
                f"[{pqr_row['radicado_pqr']}] {pqr_row['mensaje_bot']}"
                + (f" | Instrucción: {notas_asignacion}" if notas_asignacion else "")
            )

            id_orden_existente = pqr_row.get('id_orden_maestra')
            if id_orden_existente:
                cur.execute("""
                    SELECT id, id_tecnico, estado FROM maestra_gestion_activos
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (id_orden_existente, empresa_id))
                ord_prev = cur.fetchone()
                if ord_prev:
                    nuevo_est_orden = 'ASIGNADO' if str(ord_prev.get('id_tecnico') or '') != id_tec_guardar else (
                        'ASIGNADO' if ord_prev.get('estado') == 'EJECUTADO' else ord_prev.get('estado')
                    )
                    cur.execute("""
                        UPDATE maestra_gestion_activos
                        SET tipo_intervencion = %s,
                            id_tecnico = %s,
                            nombre_tecnico = %s,
                            descripcion_intervencion = %s,
                            nombre = %s,
                            estado = %s
                        WHERE id = %s AND id_empresa = %s
                    """, (
                        tipo_intervencion, id_tec_guardar, nom_tec_guardar,
                        desc_final, nombre_act_mayus, nuevo_est_orden,
                        id_orden_existente, empresa_id
                    ))
                    id_orden_final = int(id_orden_existente)
                else:
                    id_orden_existente = None

            if not id_orden_existente:
                cur.execute("""
                    INSERT INTO maestra_gestion_activos (
                        id_empresa, empresa, id_activo, id_pqr, propiedad,
                        id_cliente_empresa, cliente_empresa, clase, ubicacion,
                        nombre, tipo_intervencion, id_tecnico, nombre_tecnico,
                        descripcion_intervencion, estado
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ASIGNADO')
                """, (
                    empresa_id, ctx_aud['empresa'], pqr_row.get('id_activo'), id_pqr, pqr_row['propiedad'],
                    pqr_row.get('id_cliente_empresa'), pqr_row.get('cliente_empresa'),
                    clase_orden, pqr_row['ubicacion'], nombre_act_mayus,
                    tipo_intervencion, id_tec_guardar, nom_tec_guardar, desc_final
                ))
                id_orden_final = cur.lastrowid

            cur.execute("""
                UPDATE pqrs_whatsapp_mantenimiento
                SET id_tecnico_asignado = %s,
                    nombre_tecnico_asignado = %s,
                    id_orden_maestra = %s,
                    estado_pqr = CASE
                        WHEN estado_pqr IN ('PENDIENTE', 'RESUELTO') OR %s != %s THEN 'ASIGNADO'
                        ELSE estado_pqr
                    END,
                    fecha_asignacion = NOW()
                WHERE id = %s AND id_empresa = %s
            """, (id_tec_guardar, nom_tec_guardar, id_orden_final, prev_id_tec, id_tec_guardar, id_pqr, empresa_id))

            _registrar_auditoria_bqa(cur, ctx_aud, 'ASIGNAR_TECNICO_PQR_MANTENIMIENTO', {
                'id_pqr': id_pqr,
                'radicado_pqr': pqr_row['radicado_pqr'],
                'id_orden_maestra': id_orden_final,
                'id_tecnico': id_tec_guardar,
                'nombre_tecnico': nom_tec_guardar,
                'tipo_intervencion': tipo_intervencion
            })

            mysql.connection.commit()

            _invalidar_pulso_operador_ctrl(empresa_id, id_tec_guardar)
            if prev_id_tec and prev_id_tec != id_tec_guardar:
                _invalidar_pulso_operador_ctrl(empresa_id, prev_id_tec)
            _invalidar_pulso_controlador(empresa_id)

            pqrs = _consultar_pqrs_interno(cur, empresa_id, 'TODOS')
            ordenes = _consultar_ordenes_costos_interno(cur, empresa_id)
            tecnicos = _consultar_tecnicos_operadores_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': f'Técnico "{nom_tec_guardar}" asignado al {pqr_row["radicado_pqr"]} (Orden #{id_orden_final} notificada a su terminal).',
                'pqrs': pqrs,
                'ordenes': ordenes,
                'tecnicos': tecnicos,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al asignar técnico: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/ordenes/crear_directa', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def crear_orden_directa_activo():
    """
    Permite abrir una intervención PREVENTIVA o CORRECTIVA directamente sobre un activo
    registrado asignándola a un operador_mantenimiento de la empresa.
    """
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_activo_raw = str(data.get('id_activo') or '').strip()
    tipo_intervencion = str(data.get('tipo_intervencion') or 'PREVENTIVA').strip().upper()
    id_tecnico = str(data.get('id_tecnico') or '').strip()
    descripcion = str(data.get('descripcion_intervencion') or '').strip()

    if not id_activo_raw.isdigit():
        return jsonify({'error': 'Seleccione un activo registrado.'}), 400
    if not id_tecnico:
        return jsonify({'error': 'Seleccione un técnico asignado con perfil operador_mantenimiento.'}), 400

    if tipo_intervencion not in ('CORRECTIVA', 'PREVENTIVA'):
        tipo_intervencion = 'PREVENTIVA'

    id_activo = int(id_activo_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id, propiedad, id_cliente_empresa, cliente_empresa, clase, ubicacion, UPPER(nombre) AS nombre
                FROM activos_cliente_empresa
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_activo, empresa_id))
            act = cur.fetchone()
            if not act:
                mysql.connection.rollback()
                return jsonify({'error': 'El activo seleccionado no pertenece a su empresa.'}), 404

            cur.execute("""
                SELECT id, nombre, perfil
                FROM usuarios
                WHERE id = %s
                  AND empresa_id = %s
                  AND LOWER(TRIM(COALESCE(perfil, ''))) = 'operador_mantenimiento'
                LIMIT 1
            """, (id_tecnico, empresa_id))
            u_row = cur.fetchone()
            if not u_row:
                mysql.connection.rollback()
                return jsonify({
                    'error': 'El técnico seleccionado no pertenece a su empresa o no tiene el perfil operador_mantenimiento.'
                }), 400

            id_tec = str(u_row['id'])
            nom_tec = u_row['nombre']

            cur.execute("""
                INSERT INTO maestra_gestion_activos (
                    id_empresa, empresa, id_activo, id_pqr, propiedad,
                    id_cliente_empresa, cliente_empresa, clase, ubicacion,
                    nombre, tipo_intervencion, id_tecnico, nombre_tecnico,
                    descripcion_intervencion, estado
                ) VALUES (%s, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ASIGNADO')
            """, (
                empresa_id, ctx_aud['empresa'], act['id'], act['propiedad'],
                act.get('id_cliente_empresa'), act.get('cliente_empresa'),
                act['clase'], act['ubicacion'], act['nombre'],
                tipo_intervencion, id_tec, nom_tec,
                descripcion or f'Mantenimiento {tipo_intervencion.lower()} programado'
            ))
            id_orden = cur.lastrowid

            _registrar_auditoria_bqa(cur, ctx_aud, 'CREAR_ORDEN_DIRECTA_MAESTRA_ACTIVOS', {
                'id_orden': id_orden,
                'id_activo': act['id'],
                'nombre_activo': act['nombre'],
                'propiedad': act['propiedad'],
                'tipo_intervencion': tipo_intervencion,
                'id_tecnico': id_tec,
                'nombre_tecnico': nom_tec
            })

            mysql.connection.commit()
            _invalidar_pulso_operador_ctrl(empresa_id, id_tec)
            _invalidar_pulso_controlador(empresa_id)

            ordenes = _consultar_ordenes_costos_interno(cur, empresa_id)
            tecnicos = _consultar_tecnicos_operadores_interno(cur, empresa_id)
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': f'Orden #{id_orden} creada para el activo "{act["nombre"]}" y enviada a la terminal de {nom_tec}.',
                'ordenes': ordenes,
                'tecnicos': tecnicos,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al crear orden de mantenimiento: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


# ==============================================================================
# SECCIÓN 5: COSTOS DE EJECUCIÓN DE MANTENIMIENTO (maestra_gestion_activos)
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/ordenes_costos', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def listar_ordenes_costos():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    propiedad_f = str(request.args.get('propiedad') or '').strip().upper()
    estado_f = str(request.args.get('estado') or '').strip().upper()

    _refrescar_snapshot_lectura()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        ordenes = _consultar_ordenes_costos_interno(cur, empresa_id, propiedad_f or 'TODAS', estado_f or 'TODOS')
        contadores = _consultar_contadores_interno(cur, empresa_id)
        mysql.connection.commit()
        return jsonify({'status': 'ok', 'ordenes': ordenes, 'contadores': contadores})
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/ordenes_costos/guardar', methods=['POST'])
@login_required_custom
@controlador_mantenimiento_required
def guardar_costos_ejecucion():
    _asegurar_esquema_inspecciones_ctrl()
    data = request.get_json(silent=True) or {}
    id_orden_raw = str(data.get('id_orden') or '').strip()
    tipo_intervencion = str(data.get('tipo_intervencion') or 'CORRECTIVA').strip().upper()
    proveedor = str(data.get('proveedor_ejecutor') or '').strip()
    descripcion = str(data.get('descripcion_intervencion') or '').strip()
    nuevo_estado = str(data.get('estado') or 'EJECUTADO').strip().upper()

    if not id_orden_raw.isdigit():
        return jsonify({'error': 'ID de orden inválido.'}), 400

    if tipo_intervencion not in ('CORRECTIVA', 'PREVENTIVA'):
        tipo_intervencion = 'CORRECTIVA'
    if nuevo_estado not in ('ASIGNADO', 'EN_PROCESO', 'EJECUTADO'):
        nuevo_estado = 'EJECUTADO'

    try:
        costo_repuestos = round(max(0.0, float(data.get('costo_repuestos') or 0)), 2)
        costo_mano_obra = round(max(0.0, float(data.get('costo_mano_obra') or 0)), 2)
        costo_otros = round(max(0.0, float(data.get('costo_otros') or 0)), 2)
    except ValueError:
        return jsonify({'error': 'Los valores de costos deben ser numéricos válidos.'}), 400

    costo_total = round(costo_repuestos + costo_mano_obra + costo_otros, 2)
    id_orden = int(id_orden_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            if not empresa_id:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión de empresa inválida.'}), 401

            cur.execute("""
                SELECT id, id_pqr, id_tecnico, nombre, propiedad, cliente_empresa, estado
                FROM maestra_gestion_activos
                WHERE id = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_orden, empresa_id))
            ord_row = cur.fetchone()
            if not ord_row:
                mysql.connection.rollback()
                return jsonify({'error': 'La orden seleccionada no existe en su empresa.'}), 404

            cur.execute("""
                UPDATE maestra_gestion_activos
                SET tipo_intervencion = %s,
                    proveedor_ejecutor = %s,
                    descripcion_intervencion = %s,
                    costo_repuestos = %s,
                    costo_mano_obra = %s,
                    costo_otros = %s,
                    costo_total = %s,
                    estado = %s,
                    fecha_ejecucion = CASE WHEN %s = 'EJECUTADO' THEN COALESCE(fecha_ejecucion, NOW()) ELSE fecha_ejecucion END
                WHERE id = %s AND id_empresa = %s
            """, (
                tipo_intervencion, proveedor or None, descripcion,
                costo_repuestos, costo_mano_obra, costo_otros, costo_total,
                nuevo_estado, nuevo_estado, id_orden, empresa_id
            ))

            if ord_row.get('id_pqr'):
                estado_pqr_sync = (
                    'RESUELTO' if nuevo_estado == 'EJECUTADO'
                    else ('EN_EJECUCION' if nuevo_estado == 'EN_PROCESO' else 'ASIGNADO')
                )
                cur.execute("""
                    UPDATE pqrs_whatsapp_mantenimiento
                    SET estado_pqr = %s,
                        fecha_cierre = CASE WHEN %s = 'RESUELTO' THEN COALESCE(fecha_cierre, NOW()) ELSE fecha_cierre END
                    WHERE id = %s AND id_empresa = %s
                """, (estado_pqr_sync, estado_pqr_sync, ord_row['id_pqr'], empresa_id))

            _registrar_auditoria_bqa(cur, ctx_aud, 'REGISTRAR_COSTOS_EJECUCION_ACTIVO', {
                'id_orden': id_orden,
                'activo': ord_row['nombre'],
                'propiedad': ord_row['propiedad'],
                'cliente_empresa': ord_row.get('cliente_empresa'),
                'tipo_intervencion': tipo_intervencion,
                'costo_repuestos': costo_repuestos,
                'costo_mano_obra': costo_mano_obra,
                'costo_otros': costo_otros,
                'costo_total': costo_total,
                'estado': nuevo_estado
            })

            mysql.connection.commit()
            _invalidar_pulso_operador_ctrl(empresa_id, ord_row.get('id_tecnico'))
            _invalidar_pulso_controlador(empresa_id)

            ordenes = _consultar_ordenes_costos_interno(cur, empresa_id)
            pqrs = _consultar_pqrs_interno(cur, empresa_id, 'TODOS')
            contadores = _consultar_contadores_interno(cur, empresa_id)
            mysql.connection.commit()

            return jsonify({
                'status': 'ok',
                'message': f'Costos guardados para "{ord_row["nombre"]}" — Total: ${costo_total:,.2f} ({nuevo_estado}).',
                'ordenes': ordenes,
                'pqrs': pqrs,
                'contadores': contadores
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al guardar costos de ejecución: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


# ==============================================================================
# SECCIÓN 6: ANÁLISIS POR TIPO DE PROPIEDAD Y POR CLIENTE (TERCEROS / COMODATO)
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/analisis', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def analisis_mantenimiento_activos():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    fecha_ini = str(request.args.get('fecha_inicio') or '').strip()
    fecha_fin = str(request.args.get('fecha_fin') or '').strip()
    propiedad_f = str(request.args.get('propiedad') or '').strip().upper()
    cliente_f = str(request.args.get('id_cliente_empresa') or '').strip()
    tipo_int_f = str(request.args.get('tipo_intervencion') or '').strip().upper()

    _refrescar_snapshot_lectura()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("""
            SELECT propiedad, COUNT(*) AS cantidad_activos
            FROM activos_cliente_empresa
            WHERE id_empresa = %s
            GROUP BY propiedad
        """, (empresa_id,))
        inventario_por_prop = {r['propiedad']: int(r['cantidad_activos'] or 0) for r in cur.fetchall()}

        where_clauses = ["id_empresa = %s"]
        params = [empresa_id]

        if fecha_ini:
            where_clauses.append("DATE(COALESCE(fecha_ejecucion, fecha_registro)) >= %s")
            params.append(fecha_ini)
        if fecha_fin:
            where_clauses.append("DATE(COALESCE(fecha_ejecucion, fecha_registro)) <= %s")
            params.append(fecha_fin)
        if propiedad_f and propiedad_f != 'TODAS':
            where_clauses.append("propiedad = %s")
            params.append(propiedad_f)
        if cliente_f and cliente_f != 'TODOS':
            where_clauses.append("id_cliente_empresa = %s")
            params.append(cliente_f)
        if tipo_int_f and tipo_int_f != 'TODAS':
            where_clauses.append("tipo_intervencion = %s")
            params.append(tipo_int_f)

        where_sql = " AND ".join(where_clauses)

        cur.execute(f"""
            SELECT propiedad,
                   COUNT(*) AS total_intervenciones,
                   SUM(CASE WHEN tipo_intervencion = 'CORRECTIVA' THEN 1 ELSE 0 END) AS correctivas,
                   SUM(CASE WHEN tipo_intervencion = 'PREVENTIVA' THEN 1 ELSE 0 END) AS preventivas,
                   SUM(CASE WHEN estado = 'EJECUTADO' THEN 1 ELSE 0 END) AS ejecutadas,
                   COALESCE(SUM(costo_repuestos), 0) AS sum_repuestos,
                   COALESCE(SUM(costo_mano_obra), 0) AS sum_mano_obra,
                   COALESCE(SUM(costo_otros), 0) AS sum_otros,
                   COALESCE(SUM(costo_total), 0) AS sum_total
            FROM maestra_gestion_activos
            WHERE {where_sql}
            GROUP BY propiedad
        """, tuple(params))
        rows_prop = cur.fetchall()

        mapa_prop = {
            p: {
                'propiedad': p,
                'activos_registrados': inventario_por_prop.get(p, 0),
                'total_intervenciones': 0,
                'correctivas': 0,
                'preventivas': 0,
                'ejecutadas': 0,
                'costo_repuestos': 0.0,
                'costo_mano_obra': 0.0,
                'costo_otros': 0.0,
                'costo_total': 0.0
            }
            for p in ('PROPIO', 'TERCEROS', 'PROPIO EN COMODATO')
        }

        gasto_global = 0.0
        intervenciones_global = 0
        correctivas_global = 0
        preventivas_global = 0

        for r in rows_prop:
            p_key = r['propiedad']
            c_tot = float(r['sum_total'] or 0.0)
            cnt_i = int(r['total_intervenciones'] or 0)
            cnt_c = int(r['correctivas'] or 0)
            cnt_p = int(r['preventivas'] or 0)

            gasto_global += c_tot
            intervenciones_global += cnt_i
            correctivas_global += cnt_c
            preventivas_global += cnt_p

            if p_key in mapa_prop:
                mapa_prop[p_key].update({
                    'total_intervenciones': cnt_i,
                    'correctivas': cnt_c,
                    'preventivas': cnt_p,
                    'ejecutadas': int(r['ejecutadas'] or 0),
                    'costo_repuestos': float(r['sum_repuestos'] or 0.0),
                    'costo_mano_obra': float(r['sum_mano_obra'] or 0.0),
                    'costo_otros': float(r['sum_otros'] or 0.0),
                    'costo_total': c_tot
                })

        por_propiedad = []
        for item in mapa_prop.values():
            item['porcentaje_gasto'] = round((item['costo_total'] / gasto_global * 100.0), 1) if gasto_global > 0 else 0.0
            por_propiedad.append(item)

        cur.execute(f"""
            SELECT COALESCE(id_cliente_empresa, 'SIN_NIT') AS id_cliente_empresa,
                   COALESCE(cliente_empresa, 'Sin Cliente Asignado') AS cliente_empresa,
                   propiedad,
                   COUNT(DISTINCT ubicacion) AS sedes_intervenidas,
                   COUNT(*) AS total_intervenciones,
                   SUM(CASE WHEN tipo_intervencion = 'CORRECTIVA' THEN 1 ELSE 0 END) AS correctivas,
                   SUM(CASE WHEN tipo_intervencion = 'PREVENTIVA' THEN 1 ELSE 0 END) AS preventivas,
                   COALESCE(SUM(costo_repuestos), 0) AS costo_repuestos,
                   COALESCE(SUM(costo_mano_obra), 0) AS costo_mano_obra,
                   COALESCE(SUM(costo_otros), 0) AS costo_otros,
                   COALESCE(SUM(costo_total), 0) AS costo_total
            FROM maestra_gestion_activos
            WHERE {where_sql}
              AND propiedad IN ('TERCEROS', 'PROPIO EN COMODATO')
            GROUP BY id_cliente_empresa, cliente_empresa, propiedad
            ORDER BY costo_total DESC, total_intervenciones DESC
        """, tuple(params))
        por_cliente = _serializar_lista(cur.fetchall())

        cur.execute(f"""
            SELECT clase,
                   COUNT(*) AS total_intervenciones,
                   COALESCE(SUM(costo_total), 0) AS costo_total
            FROM maestra_gestion_activos
            WHERE {where_sql}
            GROUP BY clase
            ORDER BY costo_total DESC
        """, tuple(params))
        por_clase = _serializar_lista(cur.fetchall())

        cur.execute(f"""
            SELECT UPPER(nombre) AS nombre,
                   propiedad,
                   COALESCE(cliente_empresa, 'Interno Empresa') AS cliente_empresa,
                   clase,
                   ubicacion,
                   COUNT(*) AS intervenciones,
                   COALESCE(SUM(costo_total), 0) AS costo_total
            FROM maestra_gestion_activos
            WHERE {where_sql}
            GROUP BY nombre, propiedad, cliente_empresa, clase, ubicacion
            ORDER BY costo_total DESC, intervenciones DESC
            LIMIT 10
        """, tuple(params))
        top_activos = _serializar_lista(cur.fetchall())

        costo_promedio = round(gasto_global / intervenciones_global, 2) if intervenciones_global > 0 else 0.0

        mysql.connection.commit()
        return jsonify({
            'status': 'ok',
            'kpis': {
                'total_activos_inventario': sum(inventario_por_prop.values()),
                'total_intervenciones': intervenciones_global,
                'correctivas': correctivas_global,
                'preventivas': preventivas_global,
                'gasto_total': round(gasto_global, 2),
                'costo_promedio': costo_promedio
            },
            'por_propiedad': por_propiedad,
            'por_cliente': por_cliente,
            'por_clase': por_clase,
            'top_activos': top_activos
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        cur.close()


# ==============================================================================
# SECCIÓN 7: API E IMPRESIÓN PDF DE REPORTES DE INSPECCIÓN Y EJECUCIÓN DE PQR
# ==============================================================================
@bp_controlador_mantenimiento.route('/api/mantenimiento/listar_inspecciones', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def listar_inspecciones():
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    empresa_nombre = str(session.get('empresa') or 'Empresa')
    _refrescar_snapshot_lectura()

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT 
                i.id, 
                i.id_local, 
                i.cliente, 
                i.ubicacion, 
                DATE_FORMAT(i.fecha_inspeccion, '%%Y-%%m-%%d %%H:%%i') AS fecha_inspeccion,
                i.usuario_id,
                u.nombre AS nombre_operador,
                i.id_pqr,
                COALESCE(i.radicado_pqr, p.radicado_pqr) AS radicado_pqr,
                i.id_orden_maestra,
                COALESCE(i.propiedad, m.propiedad, p.propiedad) AS propiedad,
                COALESCE(i.cliente_empresa, m.cliente_empresa, p.cliente_empresa) AS cliente_empresa,
                UPPER(COALESCE(i.nombre_activo, m.nombre, p.nombre_activo, '')) AS nombre_activo,
                COALESCE(i.clase_activo, m.clase, p.clase_activo, '') AS clase_activo,
                COALESCE(i.tipo_intervencion, m.tipo_intervencion, '') AS tipo_intervencion
            FROM mantenimiento_inspecciones i
            LEFT JOIN usuarios u
              ON i.usuario_id = u.id AND i.id_empresa = u.empresa_id
            LEFT JOIN pqrs_whatsapp_mantenimiento p
              ON i.id_pqr = p.id AND i.id_empresa = p.id_empresa
            LEFT JOIN maestra_gestion_activos m
              ON i.id_orden_maestra = m.id AND i.id_empresa = m.id_empresa
            WHERE i.id_empresa = %s
            ORDER BY i.id DESC, i.fecha_inspeccion DESC
            LIMIT 100
        """, (empresa_id,))

        filas = cur.fetchall() or []
        inspecciones = []
        for f in filas:
            item_dict = {k: _serializar_valor(v) for k, v in dict(f).items()}
            cli_ident, etiqueta_cli, prop_norm = _resolver_cliente_y_condicion_informe(item_dict, empresa_nombre)
            item_dict['cliente'] = cli_ident
            item_dict['tipo_cliente_etiqueta'] = etiqueta_cli
            item_dict['propiedad'] = prop_norm
            inspecciones.append(item_dict)

        mysql.connection.commit()
        return jsonify(inspecciones)
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        if cur:
            cur.close()


@bp_controlador_mantenimiento.route('/api/mantenimiento/detalle_inspeccion/<int:id_inspeccion>', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def detalle_inspeccion(id_inspeccion):
    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    empresa_nombre = str(session.get('empresa') or 'Empresa')
    _refrescar_snapshot_lectura()

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            SELECT 
                i.*, 
                DATE_FORMAT(i.fecha_inspeccion, '%%Y-%%m-%%d %%H:%%i') AS fecha_inspeccion,
                u.nombre AS nombre_operador,
                COALESCE(i.radicado_pqr, p.radicado_pqr) AS radicado_pqr_resuelto,
                COALESCE(i.propiedad, m.propiedad, p.propiedad) AS propiedad_resuelta,
                COALESCE(i.cliente_empresa, m.cliente_empresa, p.cliente_empresa) AS cliente_empresa_resuelta,
                UPPER(COALESCE(i.nombre_activo, m.nombre, p.nombre_activo, '')) AS nombre_activo_resuelto,
                COALESCE(i.clase_activo, m.clase, p.clase_activo, '') AS clase_activo_resuelta,
                COALESCE(i.tipo_intervencion, m.tipo_intervencion, '') AS tipo_intervencion_resuelta,
                COALESCE(i.detalle_pqr, p.mensaje_bot, m.descripcion_intervencion, '') AS detalle_pqr_resuelto,
                p.nombre_reportante,
                p.telefono_whatsapp,
                p.estado_pqr
            FROM mantenimiento_inspecciones i
            LEFT JOIN usuarios u
              ON i.usuario_id = u.id AND i.id_empresa = u.empresa_id
            LEFT JOIN pqrs_whatsapp_mantenimiento p
              ON i.id_pqr = p.id AND i.id_empresa = p.id_empresa
            LEFT JOIN maestra_gestion_activos m
              ON i.id_orden_maestra = m.id AND i.id_empresa = m.id_empresa
            WHERE i.id = %s AND i.id_empresa = %s
        """, (id_inspeccion, empresa_id))

        cabecera = cur.fetchone()
        if not cabecera:
            mysql.connection.commit()
            return jsonify({'error': 'Inspección no encontrada o sin permisos.'}), 404

        cur.execute("""
            SELECT id, nombre, hallazgo, observaciones, foto_base64 
            FROM mantenimiento_inspeccion_items
            WHERE id_inspeccion = %s AND id_empresa = %s
            ORDER BY id ASC
        """, (id_inspeccion, empresa_id))
        items = cur.fetchall()
        mysql.connection.commit()

        cabecera_clean = {k: _serializar_valor(v) for k, v in dict(cabecera).items()}
        cabecera_clean['radicado_pqr'] = cabecera_clean.get('radicado_pqr_resuelto') or cabecera_clean.get('radicado_pqr')
        cabecera_clean['propiedad'] = cabecera_clean.get('propiedad_resuelta') or cabecera_clean.get('propiedad')
        cabecera_clean['cliente_empresa'] = cabecera_clean.get('cliente_empresa_resuelta') or cabecera_clean.get('cliente_empresa')
        cabecera_clean['nombre_activo'] = cabecera_clean.get('nombre_activo_resuelto') or cabecera_clean.get('nombre_activo')
        cabecera_clean['clase_activo'] = cabecera_clean.get('clase_activo_resuelta') or cabecera_clean.get('clase_activo')
        cabecera_clean['tipo_intervencion'] = cabecera_clean.get('tipo_intervencion_resuelta') or cabecera_clean.get('tipo_intervencion')
        cabecera_clean['detalle_pqr'] = cabecera_clean.get('detalle_pqr_resuelto') or cabecera_clean.get('detalle_pqr')

        cli_ident, etiqueta_cli, prop_norm = _resolver_cliente_y_condicion_informe(cabecera_clean, empresa_nombre)
        cabecera_clean['cliente'] = cli_ident
        cabecera_clean['tipo_cliente_etiqueta'] = etiqueta_cli
        cabecera_clean['propiedad'] = prop_norm

        return jsonify({
            'status': 'ok',
            'cabecera': cabecera_clean,
            'items': _serializar_lista(items)
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        if cur:
            cur.close()


if FPDF is not None:
    class BQAReportPDF(FPDF):
        def __init__(self, id_inspeccion, radicado_pqr=None, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.id_inspeccion = id_inspeccion
            self.radicado_pqr = radicado_pqr

        def header(self):
            logo_path = os.path.join(current_app.static_folder, 'logo_energix360.png')
            if os.path.exists(logo_path):
                self.image(logo_path, x=10, y=8, w=28)

            titulo_doc = (
                "INFORME DE EJECUCIÓN PQR E INSPECCIÓN TÉCNICA"
                if self.radicado_pqr
                else "REPORTE DE INSPECCIÓN TÉCNICA"
            )
            self.set_font("Arial", 'B', 13 if self.radicado_pqr else 14)
            self.set_text_color(0, 51, 102)
            self.cell(0, 6, _pdf_texto_seguro(titulo_doc), border=0, ln=True, align='R')
            self.set_font("Arial", '', 9)
            self.set_text_color(100, 100, 100)
            linea_id = f"ID Documento: #{self.id_inspeccion}" + (f"  |  Radicado: {self.radicado_pqr}" if self.radicado_pqr else "")
            self.cell(0, 5, _pdf_texto_seguro(linea_id), border=0, ln=True, align='R')
            self.cell(0, 5, _pdf_texto_seguro("Módulo de Mantenimiento y Gestión de Activos"), border=0, ln=True, align='R')
            self.ln(8)
            self.set_draw_color(226, 232, 240)
            self.line(15, self.get_y(), 195, self.get_y())
            self.ln(5)

        def footer(self):
            self.set_y(-20)
            self.set_draw_color(226, 232, 240)
            self.line(15, self.get_y(), 195, self.get_y())
            self.ln(2)
            self.set_font("Arial", 'B', 7)
            self.set_text_color(0, 78, 146)
            self.cell(0, 4, _pdf_texto_seguro("Generado con tecnología BQA-ONE - Sistema Master de Gestión Empresarial"), align='C', ln=True)
            self.set_font("Arial", 'I', 7)
            self.set_text_color(128, 128, 128)
            self.cell(0, 4, _pdf_texto_seguro(f"Página {self.page_no()} de {{nb}}"), align='C')


@bp_controlador_mantenimiento.route('/api/mantenimiento/pdf_inspeccion/<int:id_inspeccion>', methods=['GET'])
@login_required_custom
@controlador_mantenimiento_required
def pdf_inspeccion(id_inspeccion):
    if FPDF is None:
        return jsonify({'error': 'Librería FPDF no instalada en el backend.'}), 500

    _asegurar_esquema_inspecciones_ctrl()
    empresa_id = _obtener_empresa_id_sesion()
    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    empresa_nombre = str(session.get('empresa') or 'Empresa')
    _refrescar_snapshot_lectura()

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            SELECT 
                i.*, 
                DATE_FORMAT(i.fecha_inspeccion, '%%Y-%%m-%%d %%H:%%i') AS fecha_fmt,
                u.nombre AS nombre_operador,
                COALESCE(i.radicado_pqr, p.radicado_pqr) AS radicado_pqr_resuelto,
                COALESCE(i.propiedad, m.propiedad, p.propiedad) AS propiedad_resuelta,
                COALESCE(i.cliente_empresa, m.cliente_empresa, p.cliente_empresa) AS cliente_empresa_resuelta,
                UPPER(COALESCE(i.nombre_activo, m.nombre, p.nombre_activo, '')) AS nombre_activo_resuelto,
                COALESCE(i.clase_activo, m.clase, p.clase_activo, '') AS clase_activo_resuelta,
                COALESCE(i.tipo_intervencion, m.tipo_intervencion, '') AS tipo_intervencion_resuelta,
                COALESCE(i.detalle_pqr, p.mensaje_bot, m.descripcion_intervencion, '') AS detalle_pqr_resuelto,
                p.nombre_reportante,
                p.telefono_whatsapp
            FROM mantenimiento_inspecciones i
            LEFT JOIN usuarios u
              ON i.usuario_id = u.id AND i.id_empresa = u.empresa_id
            LEFT JOIN pqrs_whatsapp_mantenimiento p
              ON i.id_pqr = p.id AND i.id_empresa = p.id_empresa
            LEFT JOIN maestra_gestion_activos m
              ON i.id_orden_maestra = m.id AND i.id_empresa = m.id_empresa
            WHERE i.id = %s AND i.id_empresa = %s
        """, (id_inspeccion, empresa_id))
        cabecera = cur.fetchone()

        if not cabecera:
            mysql.connection.commit()
            return jsonify({'error': 'Registro no encontrado.'}), 404

        cur.execute("""
            SELECT nombre, hallazgo, observaciones, foto_base64 
            FROM mantenimiento_inspeccion_items
            WHERE id_inspeccion = %s AND id_empresa = %s
            ORDER BY id ASC
        """, (id_inspeccion, empresa_id))
        items = cur.fetchall()
        mysql.connection.commit()

        cab_norm = dict(cabecera)
        cab_norm['radicado_pqr'] = cab_norm.get('radicado_pqr_resuelto') or cab_norm.get('radicado_pqr')
        cab_norm['propiedad'] = cab_norm.get('propiedad_resuelta') or cab_norm.get('propiedad')
        cab_norm['cliente_empresa'] = cab_norm.get('cliente_empresa_resuelta') or cab_norm.get('cliente_empresa')
        cab_norm['nombre_activo'] = cab_norm.get('nombre_activo_resuelto') or cab_norm.get('nombre_activo')
        cab_norm['clase_activo'] = cab_norm.get('clase_activo_resuelta') or cab_norm.get('clase_activo')
        cab_norm['tipo_intervencion'] = cab_norm.get('tipo_intervencion_resuelta') or cab_norm.get('tipo_intervencion')
        cab_norm['detalle_pqr'] = cab_norm.get('detalle_pqr_resuelto') or cab_norm.get('detalle_pqr')

        cliente_identificado, etiqueta_tipo_cli, _ = _resolver_cliente_y_condicion_informe(cab_norm, empresa_nombre)
        radicado_doc = cab_norm.get('radicado_pqr')

        pdf = BQAReportPDF(id_inspeccion=id_inspeccion, radicado_pqr=radicado_doc)
        pdf.alias_nb_pages()
        pdf.add_page()
        pdf.set_auto_page_break(auto=True, margin=25)

        def get_abs_path(db_path):
            if not db_path:
                return None
            if db_path.startswith('/static/'):
                rel_path = db_path[8:]
                abs_path = os.path.join(current_app.static_folder, rel_path)
                if os.path.exists(abs_path):
                    return abs_path
            return None

        def render_fila_tabla(etiqueta, valor_txt):
            etiqueta_s = _pdf_texto_seguro(f" {etiqueta}")
            valor_s = _pdf_texto_seguro(f" {valor_txt or 'N/A'}")
            x_inicio = pdf.get_x()
            y_inicio = pdf.get_y()

            pdf.set_font("Arial", '', 9)
            lineas = max(1, (len(valor_s) // 68) + valor_s.count('\n') + 1)
            if len(valor_s) <= 68 and '\n' not in valor_s:
                lineas = 1

            if lineas == 1:
                pdf.set_font("Arial", 'B', 9)
                pdf.set_text_color(71, 85, 105)
                pdf.cell(55, 8, etiqueta_s, border=1, fill=True)
                pdf.set_font("Arial", '', 9)
                pdf.set_text_color(15, 23, 42)
                pdf.cell(125, 8, valor_s, border=1, ln=True)
            else:
                pdf.set_xy(x_inicio + 55, y_inicio)
                pdf.set_font("Arial", '', 9)
                pdf.set_text_color(15, 23, 42)
                pdf.multi_cell(125, 6, valor_s, border=1)
                y_fin = pdf.get_y()
                alto_real = max(8, y_fin - y_inicio)
                pdf.set_xy(x_inicio, y_inicio)
                pdf.set_font("Arial", 'B', 9)
                pdf.set_text_color(71, 85, 105)
                pdf.cell(55, alto_real, etiqueta_s, border=1, fill=True)
                pdf.set_xy(x_inicio, y_fin)

        pdf.set_fill_color(248, 250, 252)
        pdf.set_draw_color(226, 232, 240)

        lat = cab_norm.get('latitud')
        lng = cab_norm.get('longitud')
        coord_text = f"{lat}, {lng}" if lat is not None and lng is not None else "No registrada"

        datos_generales = [
            ("Empresa Operadora:", empresa_nombre),
            ("Operador / Técnico:", cab_norm.get('nombre_operador') or cab_norm.get('usuario_id')),
            ("Cliente (Propio / Tercero):", cliente_identificado),
            ("Condición del Cliente:", etiqueta_tipo_cli),
            ("Ubicación / Sede:", cab_norm.get('ubicacion') or 'N/A'),
            ("Fecha Ejecución:", cab_norm.get('fecha_fmt') or ''),
            ("Georreferenciación (GPS):", coord_text)
        ]

        for titulo, valor in datos_generales:
            render_fila_tabla(titulo, valor)

        if radicado_doc or cab_norm.get('id_pqr') or cab_norm.get('id_orden_maestra'):
            pdf.ln(6)
            pdf.set_font("Arial", 'B', 11)
            pdf.set_text_color(1, 82, 73)
            pdf.cell(0, 8, _pdf_texto_seguro("DATOS DE EJECUCIÓN DE PQR / ORDEN DE MANTENIMIENTO"), ln=True)
            pdf.line(15, pdf.get_y(), 195, pdf.get_y())
            pdf.ln(4)

            pdf.set_fill_color(236, 253, 245)
            pdf.set_draw_color(167, 243, 208)

            ref_orden = f"{radicado_doc or 'DIRECTA'}" + (
                f"  (Orden Maestra #{cab_norm['id_orden_maestra']})" if cab_norm.get('id_orden_maestra') else ""
            )
            activo_txt = f"{cab_norm.get('nombre_activo') or 'ACTIVO INTERVENIDO'}" + (
                f" [{cab_norm['clase_activo']}]" if cab_norm.get('clase_activo') else ""
            )
            datos_pqr = [
                ("Radicado PQR / Orden:", ref_orden),
                ("Tipo de Intervención:", cab_norm.get('tipo_intervencion') or 'CORRECTIVA'),
                ("Activo Intervenido:", activo_txt)
            ]
            if cab_norm.get('nombre_reportante'):
                rep_txt = f"{cab_norm['nombre_reportante']}" + (
                    f" ({cab_norm['telefono_whatsapp']})" if cab_norm.get('telefono_whatsapp') else ""
                )
                datos_pqr.append(("Reportante PQR:", rep_txt))
            if cab_norm.get('detalle_pqr'):
                datos_pqr.append(("Detalle / Solicitud PQR:", cab_norm['detalle_pqr']))

            for titulo_p, valor_p in datos_pqr:
                render_fila_tabla(titulo_p, valor_p)

            pdf.set_draw_color(226, 232, 240)

        pdf.ln(7)

        pdf.set_font("Arial", 'B', 11)
        pdf.set_text_color(0, 51, 102)
        pdf.cell(0, 8, _pdf_texto_seguro("DETALLE DE ACTIVIDADES, HALLAZGOS E INSPECCIÓN VISUAL"), ln=True)
        pdf.line(15, pdf.get_y(), 195, pdf.get_y())
        pdf.ln(5)

        for idx, item in enumerate(items, 1):
            if pdf.get_y() > 215:
                pdf.add_page()

            pdf.set_fill_color(241, 245, 249)
            pdf.set_font("Arial", 'B', 9)
            pdf.set_text_color(15, 23, 42)

            estado = str(item.get('hallazgo') or '').replace('_', ' ').upper()
            cab_item = _pdf_texto_seguro(f" Ítem {idx}: {item.get('nombre') or ''}  |  Estado: {estado}")
            pdf.cell(180, 7, cab_item, border=1, ln=True, fill=True)

            if item.get('observaciones'):
                pdf.set_font("Arial", '', 9)
                pdf.set_text_color(71, 85, 105)
                pdf.multi_cell(180, 6, _pdf_texto_seguro(f" Observaciones: {item['observaciones']}"), border=1)

            img_path = get_abs_path(item.get('foto_base64'))
            if img_path:
                if pdf.get_y() + 60 > 265:
                    pdf.add_page()
                y_img = pdf.get_y() + 2
                try:
                    pdf.image(img_path, x=17, y=y_img, w=50)
                    pdf.cell(180, 55, "", border=1, ln=True)
                except Exception:
                    pdf.set_font("Arial", 'I', 8)
                    pdf.cell(180, 10, _pdf_texto_seguro(" (Error al procesar la evidencia fotográfica)"), border=1, ln=True)
            else:
                pdf.set_font("Arial", 'I', 8)
                pdf.cell(180, 10, _pdf_texto_seguro(" (Sin evidencia fotográfica válida adjunta)"), border=1, ln=True)

            pdf.ln(4)

        pdf.ln(4)

        if pdf.get_y() > 180:
            pdf.add_page()

        pdf.set_font("Arial", 'B', 11)
        pdf.set_text_color(0, 51, 102)
        pdf.cell(0, 8, _pdf_texto_seguro("CIERRE Y CONFORMIDAD"), ln=True)
        pdf.line(15, pdf.get_y(), 195, pdf.get_y())
        pdf.ln(5)

        pdf.set_font("Arial", 'B', 9)
        pdf.set_text_color(15, 23, 42)
        pdf.cell(0, 8, _pdf_texto_seguro(f"Encargado del Área / Cliente: {cab_norm.get('encargado_nombre') or 'N/A'}"), ln=True)

        y_pos = pdf.get_y()
        pdf.set_font("Arial", 'B', 8)
        pdf.set_text_color(71, 85, 105)

        pdf.set_xy(15, y_pos)
        pdf.cell(50, 5, _pdf_texto_seguro("Firma del Encargado"), align='C')
        pdf.set_xy(75, y_pos)
        pdf.cell(50, 5, _pdf_texto_seguro("Firma del Operador"), align='C')
        pdf.set_xy(135, y_pos)
        pdf.cell(50, 5, _pdf_texto_seguro("Fotografía / Acta Física"), align='C')
        pdf.ln(5)

        firma_cli = get_abs_path(cab_norm.get('firma_base64'))
        firma_op = get_abs_path(cab_norm.get('firma_operador_base64'))
        foto_enc = get_abs_path(cab_norm.get('foto_encargado_base64'))

        img_y = y_pos + 10
        if firma_cli:
            try:
                pdf.image(firma_cli, x=15, y=img_y, w=50)
            except Exception:
                pass

        if firma_op:
            try:
                pdf.image(firma_op, x=75, y=img_y, w=50)
            except Exception:
                pass

        if foto_enc:
            try:
                pdf.image(foto_enc, x=135, y=img_y, w=50)
            except Exception:
                pass

        pdf.set_y(y_pos + 65)

        pdf.ln(5)
        pdf.set_fill_color(240, 253, 244)
        pdf.set_draw_color(34, 197, 94)
        pdf.rect(15, pdf.get_y(), 180, 22, style='DF')

        fecha_emision = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        pdf.set_y(pdf.get_y() + 4)
        pdf.set_font("Arial", 'B', 9)
        pdf.set_text_color(21, 128, 61)
        pdf.cell(180, 5, _pdf_texto_seguro("DOCUMENTO VERIFICADO Y REGISTRADO"), align='C', ln=True)
        pdf.set_font("Arial", '', 7)
        linea_track = f"Emitido: {fecha_emision} | Tracking ID: {cab_norm.get('id_local') or id_inspeccion}" + (
            f" | PQR: {radicado_doc}" if radicado_doc else ""
        )
        pdf.cell(180, 4, _pdf_texto_seguro(linea_track), align='C', ln=True)
        pdf.cell(180, 4, _pdf_texto_seguro("Los datos contenidos en este documento son inmutables tras su sincronización."), align='C', ln=True)

        salida_raw = pdf.output(dest='S')
        pdf_bytes = salida_raw.encode('latin1', 'replace') if isinstance(salida_raw, str) else bytes(salida_raw)
        nombre_archivo = (
            f"Informe_{radicado_doc}_{id_inspeccion}.pdf"
            if radicado_doc
            else f"Reporte_Inspeccion_{id_inspeccion}.pdf"
        )

        return send_file(
            io.BytesIO(pdf_bytes),
            mimetype='application/pdf',
            as_attachment=True,
            download_name=nombre_archivo
        )

    except Exception as e:
        return jsonify({'error': f'Error al generar PDF: {str(e)}'}), 500
    finally:
        if cur:
            cur.close()