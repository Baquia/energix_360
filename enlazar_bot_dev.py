# MÓDULO: UNIVERSAL | SUBMÓDULO: BOT_TELEGRAM | CONDICIÓN: OBLIGATORIO | TIPO: 1
# enlazar_bot_dev.py
import os
import sys
import json
import time
import threading
import telebot
import MySQLdb
import MySQLdb.cursors
from dotenv import load_dotenv
from telebot.apihelper import ApiTelegramException

# Garantizar resolución del paquete local `app` y del `.env` al ejecutarse desde terminal, Always-On o WSGI
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

RUTA_ENV_PROYECTO = os.path.join(BASE_DIR, ".env")
if os.path.isfile(RUTA_ENV_PROYECTO):
    load_dotenv(RUTA_ENV_PROYECTO, override=False)
else:
    load_dotenv()

from app import obtener_config_bd_entorno

# =======================================================
# CONFIGURACIÓN UNIFICADA DE ENTORNO, BD Y TOKENS (.env)
# =======================================================
CFG_BD = obtener_config_bd_entorno(cargar_env=False)
ENTORNO = CFG_BD["entorno"]


def _leer_token_glp():
    return (
        os.environ.get("TELEGRAM_TOKEN_GLP")
        or os.environ.get("TOKEN_TELEGRAM")
        or ""
    ).strip()


def _leer_token_carga():
    return (os.environ.get("TELEGRAM_TOKEN_CARGA") or "").strip()


TOKEN_GLP = _leer_token_glp()
TOKEN_CARGA = _leer_token_carga()


# =======================================================
# LÓGICA BOT 1: GLP
# =======================================================
def _construir_bot_glp(token):
    instancia = telebot.TeleBot(token)

    @instancia.message_handler(commands=['start'])
    def enviar_bienvenida_glp(message):
        print(f"DEBUG 🔍 [GLP]: Recibido /start de {message.chat.first_name}")
        markup = telebot.types.ReplyKeyboardMarkup(one_time_keyboard=True, resize_keyboard=True)
        markup.add(telebot.types.KeyboardButton(text="📱 Compartir mi número", request_contact=True))
        instancia.reply_to(
            message,
            "👋 Hola. Presiona el botón abajo para vincular tu cuenta de GLP:",
            reply_markup=markup
        )

    @instancia.message_handler(content_types=['contact'])
    def recibir_contacto_glp(message):
        procesar_contacto(message, instancia, "GLP")

    return instancia


# =======================================================
# LÓGICA BOT 2: TRANSPORTE CARGA
# =======================================================
def _construir_bot_carga(token):
    instancia = telebot.TeleBot(token)

    @instancia.message_handler(commands=['start'])
    def enviar_bienvenida_carga(message):
        print(f"DEBUG 🔍 [CARGA]: Recibido /start de {message.chat.first_name}")
        markup = telebot.types.ReplyKeyboardMarkup(one_time_keyboard=True, resize_keyboard=True)
        markup.add(telebot.types.KeyboardButton(text="📱 Compartir mi número", request_contact=True))
        instancia.reply_to(
            message,
            "🚛 Hola. Presiona el botón abajo para vincular tu cuenta de Transporte Carga:",
            reply_markup=markup
        )

    @instancia.message_handler(content_types=['contact'])
    def recibir_contacto_carga(message):
        procesar_contacto(message, instancia, "Transporte Carga")

    return instancia


bot_glp = _construir_bot_glp(TOKEN_GLP) if TOKEN_GLP else None
bot_carga = _construir_bot_carga(TOKEN_CARGA) if TOKEN_CARGA else None


# =======================================================
# LÓGICA DE BASE DE DATOS, FILTRO DE PERFILES Y AUDITORÍA LEY 8
# =======================================================
def procesar_contacto(message, bot_instance, modulo_nombre):
    if not message.contact:
        return

    tel = str(message.contact.phone_number or "").replace("+", "").replace(" ", "").strip()
    tel_busqueda = tel[-9:]
    chat_id = str(message.chat.id)

    cfg_bd = obtener_config_bd_entorno(cargar_env=False)
    print(f"DEBUG 📞 [{modulo_nombre}]: Procesando contacto {tel}. Buscando: %{tel_busqueda}")

    conn = None
    cur = None
    try:
        conn = MySQLdb.connect(
            host=cfg_bd["host"],
            user=cfg_bd["user"],
            passwd=cfg_bd["password"],
            db=cfg_bd["db"],
            port=cfg_bd["port"],
            connect_timeout=10,
            charset="utf8mb4"
        )
        cur = conn.cursor(MySQLdb.cursors.DictCursor)

        # Filtro estricto de perfiles para aislar los bots activos (GLP vs Transporte Carga)
        if modulo_nombre == "Transporte Carga":
            query_sql = """
                SELECT *
                FROM usuarios
                WHERE telefono LIKE %s
                  AND empresa_id IS NOT NULL
                  AND TRIM(LOWER(perfil)) IN (
                      'operador_flotacarga',
                      'gestor_flotacarga',
                      'controlador_transportecarga',
                      'controlador_flotacarga',
                      'operador_bascula'
                  )
            """
        else:
            query_sql = """
                SELECT *
                FROM usuarios
                WHERE telefono LIKE %s
                  AND empresa_id IS NOT NULL
                  AND (
                      perfil IS NULL
                      OR TRIM(LOWER(perfil)) NOT IN (
                          'operador_flotacarga',
                          'gestor_flotacarga',
                          'controlador_transportecarga',
                          'controlador_flotacarga',
                          'operador_bascula'
                      )
                  )
            """

        cur.execute(query_sql, (f"%{tel_busqueda}",))
        usuarios = cur.fetchall()

        if len(usuarios) == 0:
            bot_instance.reply_to(
                message,
                f"El número {tel} no está registrado en tu perfil de {modulo_nombre}."
            )
            return

        # Actualizar vínculo en todos los registros válidos del titular (Ley 1 + Ley 5 + Ley 8)
        nombres_vinculados = []
        for intento in range(3):
            try:
                nombres_vinculados = []
                for user in usuarios:
                    uid = user['id']
                    emp_raw = str(user['empresa_id']).strip()
                    emp_id = int(emp_raw) if emp_raw.isdigit() else emp_raw
                    nombre_u = str(user.get('nombre') or user.get('usuario') or 'Usuario').strip()
                    empresa_nom = str(user.get('empresa') or '').strip()
                    cedula_u = str(user.get('cedula') or user.get('documento') or uid).strip()

                    if not empresa_nom:
                        cur.execute(
                            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
                            (emp_raw,)
                        )
                        row_emp = cur.fetchone()
                        empresa_nom = (
                            str(row_emp['nombre_comercial']).strip()
                            if row_emp and row_emp.get('nombre_comercial')
                            else f"Empresa_{emp_raw}"
                        )

                    cur.execute(
                        "SELECT id FROM usuarios WHERE id = %s AND empresa_id = %s FOR UPDATE",
                        (uid, emp_id)
                    )
                    cur.execute(
                        "UPDATE usuarios SET telegram_id = %s WHERE id = %s AND empresa_id = %s",
                        (chat_id, uid, emp_id)
                    )

                    detalle_audit = json.dumps({
                        "accion": "vincular_telegram",
                        "modulo": modulo_nombre,
                        "usuario_id": uid,
                        "telefono": tel,
                        "telegram_id": chat_id
                    }, ensure_ascii=False)

                    cur.execute("""
                        INSERT INTO `registro_operaciones_bqa_one`
                            (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
                        VALUES
                            (%s, %s, %s, 'enlazar_bot_dev', %s, %s, %s)
                    """, (
                        empresa_nom,
                        emp_id,
                        f"BOT_{modulo_nombre.upper().replace(' ', '_')}",
                        detalle_audit,
                        nombre_u,
                        cedula_u
                    ))

                    if nombre_u not in nombres_vinculados:
                        nombres_vinculados.append(nombre_u)

                conn.commit()
                break
            except MySQLdb.OperationalError as e_op:
                conn.rollback()
                if e_op.args and e_op.args[0] in (1213, 1205) and intento < 2:
                    time.sleep(0.25 * (intento + 1))
                    continue
                raise e_op

        bot_instance.reply_to(
            message,
            f"✅ ¡Vínculo exitoso en {modulo_nombre} para {', '.join(nombres_vinculados)}!"
        )

    except MySQLdb.Error as e:
        if conn:
            try:
                conn.rollback()
            except Exception:
                pass
        print(f"⛔ Error MySQL en procesar_contacto [{modulo_nombre}]: {e}")
        bot_instance.reply_to(message, "Error interno de servidor al conectar con la base de datos.")
    except Exception as e_gen:
        print(f"⛔ Error inesperado en procesar_contacto [{modulo_nombre}]: {e_gen}")
        bot_instance.reply_to(message, "Ocurrió un error inesperado al procesar tu solicitud.")
    finally:
        if cur:
            try:
                cur.close()
            except Exception:
                pass
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def correr_bot(bot_instance, bot_nombre):
    print(f"🚀 BOT {bot_nombre} CORRIENDO...")
    while True:
        try:
            bot_instance.infinity_polling(timeout=60, long_polling_timeout=30, skip_pending=True)
        except ApiTelegramException as e:
            if getattr(e, "error_code", None) == 409:
                print(f"⚠️ [{bot_nombre}]: Detectada otra instancia activa (409 Conflict). Pausando polling en este worker 30s...")
                time.sleep(30)
            else:
                print(f"DEBUG 🔥 [{bot_nombre}]: ApiTelegramException: {e}. Reconectando en 5s...")
                time.sleep(5)
        except Exception as e:
            print(f"DEBUG 🔥 [{bot_nombre}]: Excepción general en polling: {e}")
            time.sleep(5)


def _adquirir_candado_unico_proceso():
    """
    Evita que múltiples workers WSGI arranquen infinity_polling al mismo tiempo (Error 409 en Telegram),
    sin emplear variables globales (Ley 2).
    """
    if getattr(iniciar_todos_los_bots, "_bots_iniciados", False):
        return False

    if os.name != "nt":
        try:
            import fcntl
            lock_path = "/tmp/bqa_one_telegram_polling.lock"
            fh = open(lock_path, "w")
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            setattr(iniciar_todos_los_bots, "_lock_fh", fh)
        except (IOError, OSError):
            print("ℹ️ [Telegram Bots] Otro worker ya posee el candado activo de polling. Omitiendo duplicado.")
            return False
        except Exception:
            pass

    setattr(iniciar_todos_los_bots, "_bots_iniciados", True)
    return True


def _lanzar_hilo_bot(bot_instance, bot_name):
    try:
        bot_instance.remove_webhook()
        print(f"DEBUG 🧹 [{bot_name}]: Webhook eliminado correctamente.")
    except Exception as e_wh:
        print(f"DEBUG ⚠️ [{bot_name}]: No se pudo limpiar webhook: {e_wh}")

    threading.Thread(target=correr_bot, args=(bot_instance, bot_name), daemon=True).start()


def _verificar_y_levantar_bots_pendientes(es_arranque_inicial=False):
    """
    Recarga determinísticamente BASE_DIR/.env y levanta cualquier bot cuyo token
    haya sido configurado tras el inicio del proceso Always-On (Ley 2: cero globales).
    """
    if os.path.isfile(RUTA_ENV_PROYECTO):
        load_dotenv(RUTA_ENV_PROYECTO, override=False)

    glp_activo = getattr(iniciar_todos_los_bots, "_glp_corriendo", False)
    carga_activo = getattr(iniciar_todos_los_bots, "_carga_corriendo", False)

    if not glp_activo:
        tk_glp = _leer_token_glp()
        if tk_glp:
            instancia_glp = bot_glp if (bot_glp and TOKEN_GLP == tk_glp) else _construir_bot_glp(tk_glp)
            _lanzar_hilo_bot(instancia_glp, "GLP")
            setattr(iniciar_todos_los_bots, "_glp_corriendo", True)
            glp_activo = True
        elif es_arranque_inicial:
            print(f"⚠️ [GLP]: TELEGRAM_TOKEN_GLP no configurado en {RUTA_ENV_PROYECTO} / os.environ. Bot omitido.")

    if not carga_activo:
        tk_carga = _leer_token_carga()
        if tk_carga:
            instancia_carga = bot_carga if (bot_carga and TOKEN_CARGA == tk_carga) else _construir_bot_carga(tk_carga)
            _lanzar_hilo_bot(instancia_carga, "TRANSPORTE CARGA")
            setattr(iniciar_todos_los_bots, "_carga_corriendo", True)
            carga_activo = True
        elif es_arranque_inicial:
            print(f"⚠️ [TRANSPORTE CARGA]: TELEGRAM_TOKEN_CARGA no configurado en {RUTA_ENV_PROYECTO} / os.environ. Bot omitido.")

    if es_arranque_inicial and not glp_activo and not carga_activo:
        print("❌ No hay tokens de Telegram configurados. Servicio en espera con auto-verificación cada 60s.")


def iniciar_todos_los_bots():
    if not _adquirir_candado_unico_proceso():
        return

    print(
        f"Iniciando servicios Telegram BQA-ONE "
        f"(Entorno: {ENTORNO.upper()} | BD: {CFG_BD['db']})..."
    )
    _verificar_y_levantar_bots_pendientes(es_arranque_inicial=True)


if __name__ == "__main__":
    iniciar_todos_los_bots()
    try:
        while True:
            time.sleep(60)
            if getattr(iniciar_todos_los_bots, "_bots_iniciados", False) and (
                not getattr(iniciar_todos_los_bots, "_glp_corriendo", False)
                or not getattr(iniciar_todos_los_bots, "_carga_corriendo", False)
            ):
                _verificar_y_levantar_bots_pendientes(es_arranque_inicial=False)
    except KeyboardInterrupt:
        print("🛑 Servicio de Bots Telegram detenido manualmente.")
        sys.exit(0)