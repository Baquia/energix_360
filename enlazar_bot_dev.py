# enlazar_bot_dev.py
import os
import json
import telebot
import MySQLdb
import threading
import sys
import time
from telebot.apihelper import ApiTelegramException

# =======================================================
# CONFIGURACIÓN DE ENTORNO Y BASE DE DATOS
# =======================================================
ENTORNO = os.environ.get("BQA_ENTORNO", "produccion").strip().lower()

if ENTORNO == "desarrollo":
    DB_HOST = os.environ.get("DB_HOST", "127.0.0.1")
    DB_USER = os.environ.get("DB_USER", "root")
    DB_PASS = os.environ.get("DB_PASS", "")
    DB_NAME = os.environ.get("DB_NAME", "energix_360")
else:
    DB_HOST = os.environ.get("DB_HOST", "baquiasoft.mysql.pythonanywhere-services.com")
    DB_USER = os.environ.get("DB_USER", "baquiasoft")
    DB_PASS = os.environ.get("DB_PASS", "Ataraxia123*/")
    DB_NAME = os.environ.get("DB_NAME", "baquiasoft$energix_v2")

TOKEN_GLP = os.environ.get("TELEGRAM_TOKEN_GLP", "8526515342:AAFDZuD3Qu-3Sc5VRfN9Wf_NoGh44YE25oE")
TOKEN_ESPECIAL = os.environ.get("TELEGRAM_TOKEN_ESPECIAL", "8841682239:AAFOj8TpeOW4ulhIkNoIyGaTZ2MLlI9ydVo")
TOKEN_CARGA = os.environ.get("TELEGRAM_TOKEN_CARGA", "9048182085:AAEKMgL6cCWbybgZtvbQfov29B-FIJ1uWNo")

bot_glp = telebot.TeleBot(TOKEN_GLP)
bot_especial = telebot.TeleBot(TOKEN_ESPECIAL)
bot_carga = telebot.TeleBot(TOKEN_CARGA)

# =======================================================
# LÓGICA BOT 1: GLP
# =======================================================
@bot_glp.message_handler(commands=['start'])
def enviar_bienvenida_glp(message):
    print(f"DEBUG 🔍 [GLP]: Recibido /start de {message.chat.first_name}")
    markup = telebot.types.ReplyKeyboardMarkup(one_time_keyboard=True, resize_keyboard=True)
    markup.add(telebot.types.KeyboardButton(text="📱 Compartir mi número", request_contact=True))
    bot_glp.reply_to(message, "👋 Hola. Presiona el botón abajo para vincular tu cuenta de GLP:", reply_markup=markup)

@bot_glp.message_handler(content_types=['contact'])
def recibir_contacto_glp(message):
    procesar_contacto(message, bot_glp, "GLP")

# =======================================================
# LÓGICA BOT 2: TRANSPORTE ESPECIAL
# =======================================================
@bot_especial.message_handler(commands=['start'])
def enviar_bienvenida_especial(message):
    print(f"DEBUG 🔍 [ESPECIAL]: Recibido /start de {message.chat.first_name}")
    markup = telebot.types.ReplyKeyboardMarkup(one_time_keyboard=True, resize_keyboard=True)
    markup.add(telebot.types.KeyboardButton(text="📱 Compartir mi número", request_contact=True))
    bot_especial.reply_to(message, "🚐 Hola. Presiona el botón abajo para vincular tu cuenta de Transporte Especial:", reply_markup=markup)

@bot_especial.message_handler(content_types=['contact'])
def recibir_contacto_especial(message):
    procesar_contacto(message, bot_especial, "Transporte Especial")

# =======================================================
# LÓGICA BOT 3: TRANSPORTE CARGA
# =======================================================
@bot_carga.message_handler(commands=['start'])
def enviar_bienvenida_carga(message):
    print(f"DEBUG 🔍 [CARGA]: Recibido /start de {message.chat.first_name}")
    markup = telebot.types.ReplyKeyboardMarkup(one_time_keyboard=True, resize_keyboard=True)
    markup.add(telebot.types.KeyboardButton(text="📱 Compartir mi número", request_contact=True))
    bot_carga.reply_to(message, "🚛 Hola. Presiona el botón abajo para vincular tu cuenta de Transporte Carga:", reply_markup=markup)

@bot_carga.message_handler(content_types=['contact'])
def recibir_contacto_carga(message):
    procesar_contacto(message, bot_carga, "Transporte Carga")

# =======================================================
# LÓGICA DE BASE DE DATOS, FILTRO DE PERFILES Y AUDITORÍA LEY 8
# =======================================================
def procesar_contacto(message, bot_instance, modulo_nombre):
    if not message.contact:
        return

    tel = str(message.contact.phone_number or "").replace("+", "").replace(" ", "").strip()
    tel_busqueda = tel[-9:]
    chat_id = str(message.chat.id)

    print(f"DEBUG 📞 [{modulo_nombre}]: Procesando contacto {tel}. Buscando: %{tel_busqueda}")

    conn = None
    cur = None
    try:
        conn = MySQLdb.connect(host=DB_HOST, user=DB_USER, passwd=DB_PASS, db=DB_NAME, connect_timeout=10, charset="utf8mb4")
        cur = conn.cursor(MySQLdb.cursors.DictCursor)

        # Filtro de perfiles aplicado a TODOS los usuarios para evitar colisión entre los 3 bots
        if modulo_nombre == "Transporte Especial":
            query_sql = """
                SELECT *
                FROM usuarios
                WHERE telefono LIKE %s
                  AND empresa_id IS NOT NULL
                  AND TRIM(LOWER(perfil)) IN ('operador_flotaespecial', 'controlador_flotaespecial')
            """
        elif modulo_nombre == "Transporte Carga":
            query_sql = """
                SELECT *
                FROM usuarios
                WHERE telefono LIKE %s
                  AND empresa_id IS NOT NULL
                  AND TRIM(LOWER(perfil)) IN ('operador_flotacarga', 'gestor_flotacarga', 'controlador_transportecarga', 'operador_bascula')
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
                          'operador_flotaespecial',
                          'controlador_flotaespecial',
                          'operador_flotacarga',
                          'gestor_flotacarga',
                          'controlador_transportecarga',
                          'operador_bascula'
                      )
                  )
            """

        cur.execute(query_sql, (f"%{tel_busqueda}",))
        usuarios = cur.fetchall()

        if len(usuarios) == 0:
            bot_instance.reply_to(message, f"El número {tel} no está registrado en tu perfil de {modulo_nombre}.")
            return

        # Actualizar vínculo en todos los registros válidos del mismo titular en este módulo (con bloqueo FOR UPDATE y Ley 1)
        nombres_vinculados = []
        for intento in range(3):
            try:
                nombres_vinculados = []
                for user in usuarios:
                    uid = user['id']
                    emp_id = int(user['empresa_id'])
                    nombre_u = str(user.get('nombre') or user.get('usuario') or 'Usuario').strip()
                    empresa_nom = str(user.get('empresa') or f"Empresa_{emp_id}").strip()
                    cedula_u = str(user.get('cedula') or user.get('documento') or uid).strip()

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
                if e_op.args and e_op.args[0] == 1213 and intento < 2:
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


def iniciar_todos_los_bots():
    if not _adquirir_candado_unico_proceso():
        return

    print(f"Iniciando servicios Telegram BQA-ONE (Entorno: {ENTORNO.upper()})...")

    bots_activos = [(bot_glp, "GLP"), (bot_especial, "ESPECIAL"), (bot_carga, "CARGA")]
    for bot_instance, bot_name in bots_activos:
        try:
            bot_instance.remove_webhook()
            print(f"DEBUG 🧹 [{bot_name}]: Webhook eliminado correctamente.")
        except Exception as e_wh:
            print(f"DEBUG ⚠️ [{bot_name}]: No se pudo limpiar webhook: {e_wh}")

    threading.Thread(target=correr_bot, args=(bot_glp, "GLP"), daemon=True).start()
    threading.Thread(target=correr_bot, args=(bot_especial, "TRANSPORTE ESPECIAL"), daemon=True).start()
    threading.Thread(target=correr_bot, args=(bot_carga, "TRANSPORTE CARGA"), daemon=True).start()