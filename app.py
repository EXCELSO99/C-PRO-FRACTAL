
import hashlib
import json
import os
import platform
import shutil
import socket
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from flask import Flask, jsonify, request

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 1: NUCLEO BASE DE ESTRUCTURA, RUTAS Y DIAGNOSTICO
# ==============================================================================
# Modulo base de la Etapa 1 del motor C-Pro-Fractal.
# Responsabilidades de esta etapa:
#   1. Definir constantes, rutas y perfiles del proyecto.
#   2. Construir y validar la jerarquia de carpetas del sistema.
#   3. Comprobar permisos de lectura, escritura y ejecucion/acceso seguro.
#   4. Registrar eventos estructurados en archivos de log rotativos simples.
#   5. Guardar y leer snapshots de estado en formato JSON.
#   6. Exponer endpoints HTTP limpios para inspeccionar y verificar la Etapa 1.
#   7. Mantener el bloque de arranque `if __name__ == "__main__":` al final
#      para facilitar la incorporacion progresiva de las siguientes etapas.
# ==============================================================================

PROYECTO_NOMBRE: str = "C-Pro-Fractal"
PROYECTO_CODIGO_INTERNO: str = "CPF-CORE"
PROYECTO_VERSION: str = "0.1.0-etapa1"
ARQUITECTURA_NOMBRE: str = "RACM - Enrutamiento Adaptativo y Memoria Fractal"
ETAPA_ACTUAL: int = 1
TOTAL_ETAPAS_PLAN: int = 140
BLOQUES_PLAN: int = 20
ETAPAS_POR_BLOQUE: int = 7

BASE_DIR: Path = Path(__file__).resolve().parent
DATA_DIR: Path = BASE_DIR / "data"
LOGS_DIR: Path = BASE_DIR / "logs"
BACKUPS_DIR: Path = BASE_DIR / "backups"
CACHE_DIR: Path = BASE_DIR / "cache"
SCHEMAS_DIR: Path = BASE_DIR / "schemas"
TEMP_DIR: Path = BASE_DIR / "tmp"

MANIFEST_FILE: Path = DATA_DIR / "etapa_1_manifest.json"
SNAPSHOT_FILE: Path = DATA_DIR / "etapa_1_estado.json"
HEALTH_REPORT_FILE: Path = DATA_DIR / "etapa_1_salud.json"
BOOT_LOG_FILE: Path = LOGS_DIR / "etapa_1_arranque.log"
AUDIT_LOG_FILE: Path = LOGS_DIR / "etapa_1_auditoria.log"

MAX_LOG_BYTES: int = 512 * 1024
MAX_LOG_ARCHIVOS: int = 5
MAX_LINEAS_CONSULTA: int = 500
DEFAULT_LINEAS_CONSULTA: int = 50
DEFAULT_PORT: int = 5000
DEFAULT_HOST: str = "0.0.0.0"

_LOCK_ESTADO = threading.RLock()
_LOCK_LOG = threading.RLock()
_TIEMPO_ARRANQUE_MONO: float = time.monotonic()


@dataclass
class DefinicionDirectorio:
    clave: str
    ruta: Path
    descripcion: str
    critico: bool = True
    limpiar_en_mantenimiento: bool = False


@dataclass
class ResultadoVerificacionDirectorio:
    clave: str
    ruta: str
    descripcion: str
    critico: bool
    existe_previo: bool
    existe_actual: bool
    creado_ahora: bool
    es_directorio: bool
    legible: bool
    escribible: bool
    prueba_escritura_ok: bool
    prueba_lectura_ok: bool
    prueba_borrado_ok: bool
    espacio_libre_bytes: Optional[int]
    espacio_total_bytes: Optional[int]
    error: Optional[str] = None


@dataclass
class EventoRegistro:
    timestamp_utc: str
    nivel: str
    etapa: int
    categoria: str
    mensaje: str
    metadatos: Dict[str, Any] = field(default_factory=dict)

    def a_linea_texto(self) -> str:
        meta_str = ""
        if self.metadatos:
            try:
                meta_str = " | " + json.dumps(
                    self.metadatos, ensure_ascii=False, separators=(",", ":")
                )
            except (TypeError, ValueError):
                meta_str = " | meta_no_serializable"
        return (
            f"[{self.timestamp_utc}] [{self.nivel}] "
            f"[ETAPA:{self.etapa}] [{self.categoria}] {self.mensaje}{meta_str}"
        )


@dataclass
class ResumenEtapa1:
    proyecto: str
    codigo_interno: str
    version: str
    arquitectura: str
    etapa_actual: int
    total_etapas_plan: int
    bloque_actual: int
    posicion_en_bloque: int
    estado_general: str
    generado_utc: str
    uptime_segundos: float
    entorno: Dict[str, Any]
    directorios: List[Dict[str, Any]]
    archivos_sistema: Dict[str, str]
    siguiente_etapa: Dict[str, Any]


CATALOGO_DIRECTORIOS: List[DefinicionDirectorio] = [
    DefinicionDirectorio(
        clave="base",
        ruta=BASE_DIR,
        descripcion="Directorio raiz del proyecto C-Pro-Fractal",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="datos",
        ruta=DATA_DIR,
        descripcion="Almacenamiento de estados, snapshots y bases ligeras",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="registros",
        ruta=LOGS_DIR,
        descripcion="Registros operativos, de arranque y de auditoria",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="respaldos",
        ruta=BACKUPS_DIR,
        descripcion="Copias de seguridad locales de estado y configuracion",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="cache",
        ruta=CACHE_DIR,
        descripcion="Espacio de cache temporal para estructuras y consultas",
        critico=False,
        limpiar_en_mantenimiento=True,
    ),
    DefinicionDirectorio(
        clave="esquemas",
        ruta=SCHEMAS_DIR,
        descripcion="Definiciones de formatos, contratos y plantillas",
        critico=False,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="temporal",
        ruta=TEMP_DIR,
        descripcion="Archivos transitorios de verificacion y lotes",
        critico=False,
        limpiar_en_mantenimiento=True,
    ),
]


# ==============================================================================
# UTILIDADES DE TIEMPO, HASH Y ENTORNO
# ==============================================================================

def obtener_timestamp_utc() -> str:
    """Retorna la fecha y hora actual en UTC formato ISO-8601."""
    return datetime.now(timezone.utc).isoformat()


def obtener_uptime_segundos() -> float:
    """Retorna el tiempo transcurrido en segundos desde el inicio del modulo."""
    return round(max(0.0, time.monotonic() - _TIEMPO_ARRANQUE_MONO), 4)


def calcular_sha256_texto(texto: str) -> str:
    """Calcula el hash SHA-256 hexadecimal de una cadena UTF-8."""
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()


def calcular_sha256_archivo(ruta_archivo: Path) -> Optional[str]:
    """Calcula el hash SHA-256 de un archivo si existe y es legible."""
    if not ruta_archivo.exists() or not ruta_archivo.is_file():
        return None
    digest = hashlib.sha256()
    try:
        with ruta_archivo.open("rb") as fh:
            while True:
                bloque = fh.read(65536)
                if not bloque:
                    break
                digest.update(bloque)
        return digest.hexdigest()
    except OSError:
        return None


def parsear_entero_seguro(
    valor: Any,
    defecto: int,
    minimo: Optional[int] = None,
    maximo: Optional[int] = None,
) -> int:
    """Convierte un valor a entero de forma segura aplicando limites opcionales."""
    try:
        numero = int(str(valor).strip())
    except (TypeError, ValueError):
        numero = defecto

    if minimo is not None and numero < minimo:
        numero = minimo
    if maximo is not None and numero > maximo:
        numero = maximo
    return numero


def leer_env_limpio(clave: str, defecto: str = "") -> str:
    """Lee una variable de entorno recortando espacios extremos."""
    raw = os.environ.get(clave)
    if raw is None:
        return defecto
    return raw.strip()


def obtener_hostname_seguro() -> str:
    """Obtiene el nombre del host sin lanzar excepciones."""
    try:
        return socket.gethostname()
    except OSError:
        return "desconocido"


def obtener_espacio_disco(ruta: Path) -> Tuple[Optional[int], Optional[int]]:
    """Obtiene espacio libre y total en bytes para la ruta indicada."""
    objetivo = ruta if ruta.exists() else ruta.parent
    try:
        uso = shutil.disk_usage(objetivo)
        return int(uso.free), int(uso.total)
    except OSError:
        return None, None


def recolectar_info_entorno() -> Dict[str, Any]:
    """Recopila datos utiles del interprete Python, sistema y variables clave."""
    puerto = parsear_entero_seguro(
        leer_env_limpio("PORT", str(DEFAULT_PORT)),
        defecto=DEFAULT_PORT,
        minimo=1,
        maximo=65535,
    )
    entorno_app = leer_env_limpio("CPF_ENV", "desarrollo")
    debug_raw = leer_env_limpio("CPF_DEBUG", "false").lower()
    debug_activo = debug_raw in ("1", "true", "yes", "si", "on")

    return {
        "python_version": sys.version.split()[0],
        "python_version_completa": sys.version.replace("\n", " "),
        "plataforma": sys.platform,
        "sistema_operativo": platform.system(),
        "release_so": platform.release(),
        "arquitectura_maquina": platform.machine(),
        "hostname": obtener_hostname_seguro(),
        "pid": os.getpid(),
        "cwd": os.getcwd(),
        "puerto_configurado": puerto,
        "entorno_app": entorno_app,
        "debug_solicitado": debug_activo,
        "variables_entorno_relevantes": {
            "PORT_definida": "PORT" in os.environ,
            "CPF_ENV_definida": "CPF_ENV" in os.environ,
            "RENDER_definida": "RENDER" in os.environ,
        },
    }


# ==============================================================================
# GESTION DE REGISTROS (LOGS) CON ROTACION SIMPLE
# ==============================================================================

def _rotar_archivo_log_si_aplica(archivo_log: Path) -> None:
    """Rota el archivo de log si supera MAX_LOG_BYTES."""
    if not archivo_log.exists() or not archivo_log.is_file():
        return
    try:
        tamano = archivo_log.stat().st_size
    except OSError:
        return

    if tamano < MAX_LOG_BYTES:
        return

    mas_antiguo = archivo_log.parent / f"{archivo_log.name}.{MAX_LOG_ARCHIVOS}"
    if mas_antiguo.exists():
        try:
            mas_antiguo.unlink()
        except OSError:
            pass

    for indice in range(MAX_LOG_ARCHIVOS - 1, 0, -1):
        origen = archivo_log.parent / f"{archivo_log.name}.{indice}"
        destino = archivo_log.parent / f"{archivo_log.name}.{indice + 1}"
        if origen.exists():
            try:
                origen.replace(destino)
            except OSError:
                pass

    destino_1 = archivo_log.parent / f"{archivo_log.name}.1"
    try:
        archivo_log.replace(destino_1)
    except OSError:
        pass


def escribir_evento_log(
    mensaje: str,
    nivel: str = "INFO",
    categoria: str = "SISTEMA",
    metadatos: Optional[Dict[str, Any]] = None,
    archivo_objetivo: Optional[Path] = None,
) -> EventoRegistro:
    """Registra un evento en el log de arranque o en el archivo indicado."""
    nivel_limpio = (nivel or "INFO").strip().upper()
    if nivel_limpio not in ("DEBUG", "INFO", "WARN", "ERROR", "AUDIT"):
        nivel_limpio = "INFO"

    categoria_limpia = (categoria or "SISTEMA").strip().upper()
    evento = EventoRegistro(
        timestamp_utc=obtener_timestamp_utc(),
        nivel=nivel_limpio,
        etapa=ETAPA_ACTUAL,
        categoria=categoria_limpia,
        mensaje=str(mensaje),
        metadatos=metadatos or {},
    )

    destino = archivo_objetivo or BOOT_LOG_FILE
    linea = evento.a_linea_texto() + "\n"

    with _LOCK_LOG:
        try:
            destino.parent.mkdir(parents=True, exist_ok=True)
            _rotar_archivo_log_si_aplica(destino)
            with destino.open("a", encoding="utf-8") as fh:
                fh.write(linea)
        except OSError:
            pass

    return evento


def escribir_auditoria(
    accion: str,
    detalle: str,
    metadatos: Optional[Dict[str, Any]] = None,
) -> EventoRegistro:
    """Registra una accion relevante en el log de auditoria de la Etapa 1."""
    return escribir_evento_log(
        mensaje=f"[{accion}] {detalle}",
        nivel="AUDIT",
        categoria="AUDITORIA",
        metadatos=metadatos,
        archivo_objetivo=AUDIT_LOG_FILE,
    )


def leer_lineas_log(
    archivo_log: Optional[Path] = None,
    limite: int = DEFAULT_LINEAS_CONSULTA,
    nivel_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Lee lineas de un archivo de log con limite y filtro opcional por nivel."""
    objetivo = archivo_log or BOOT_LOG_FILE
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_LINEAS_CONSULTA,
        minimo=1,
        maximo=MAX_LINEAS_CONSULTA,
    )
    nivel_norm = nivel_filtro.strip().upper() if nivel_filtro else None

    if not objetivo.exists() or not objetivo.is_file():
        return {
            "archivo": str(objetivo),
            "existe": False,
            "total_lineas_archivo": 0,
            "lineas_devueltas": 0,
            "lineas": [],
        }

    try:
        todas = objetivo.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        return {
            "archivo": str(objetivo),
            "existe": True,
            "error": str(exc),
            "total_lineas_archivo": 0,
            "lineas_devueltas": 0,
            "lineas": [],
        }

    if nivel_norm:
        marcador = f"[{nivel_norm}]"
        filtradas = [linea for linea in todas if marcador in linea]
    else:
        filtradas = todas

    recorte = filtradas[-limite_seguro:]
    return {
        "archivo": str(objetivo),
        "existe": True,
        "tamano_bytes": objetivo.stat().st_size,
        "sha256": calcular_sha256_archivo(objetivo),
        "total_lineas_archivo": len(todas),
        "total_coincidentes": len(filtradas),
        "lineas_devueltas": len(recorte),
        "lineas": recorte,
    }


# ==============================================================================
# VERIFICACION Y PREPARACION DE ESTRUCTURA DE CARPETAS
# ==============================================================================

def _probar_ciclo_archivo_temporal(directorio: Path) -> Tuple[bool, bool, bool, Optional[str]]:
    """Valida escritura, lectura y eliminacion de un archivo de prueba."""
    archivo_prueba = directorio / f".cpf_etapa1_probe_{os.getpid()}.tmp"
    contenido_esperado = f"CPF-ETAPA1-{obtener_timestamp_utc()}"
    escritura_ok = False
    lectura_ok = False
    borrado_ok = False

    try:
        archivo_prueba.write_text(contenido_esperado, encoding="utf-8")
        escritura_ok = archivo_prueba.exists() and archivo_prueba.is_file()
    except OSError as exc:
        return False, False, False, f"Fallo de escritura: {exc}"

    try:
        leido = archivo_prueba.read_text(encoding="utf-8")
        lectura_ok = leido == contenido_esperado
    except OSError as exc:
        return escritura_ok, False, False, f"Fallo de lectura: {exc}"

    try:
        if archivo_prueba.exists():
            archivo_prueba.unlink()
        borrado_ok = not archivo_prueba.exists()
    except OSError as exc:
        return escritura_ok, lectura_ok, False, f"Fallo de borrado: {exc}"

    return escritura_ok, lectura_ok, borrado_ok, None


def verificar_directorio_definido(def_dir: DefinicionDirectorio) -> ResultadoVerificacionDirectorio:
    """Crea el directorio si falta y ejecuta pruebas completas de estado y acceso."""
    ruta = def_dir.ruta
    existe_previo = ruta.exists()
    creado_ahora = False
    error_msg: Optional[str] = None

    if not existe_previo:
        try:
            ruta.mkdir(parents=True, exist_ok=True)
            creado_ahora = True
        except OSError as exc:
            error_msg = f"No se pudo crear el directorio: {exc}"

    existe_actual = ruta.exists()
    es_directorio = ruta.is_dir() if existe_actual else False
    legible = os.access(ruta, os.R_OK) if existe_actual else False
    escribible = os.access(ruta, os.W_OK) if existe_actual else False

    escritura_ok = False
    lectura_ok = False
    borrado_ok = False

    if es_directorio and escribible and legible:
        escritura_ok, lectura_ok, borrado_ok, error_probe = _probar_ciclo_archivo_temporal(ruta)
        if error_probe and not error_msg:
            error_msg = error_probe
    elif existe_actual and not escribible and not error_msg:
        error_msg = "Directorio sin permiso de escritura"

    libre, total = obtener_espacio_disco(ruta)

    return ResultadoVerificacionDirectorio(
        clave=def_dir.clave,
        ruta=str(ruta),
        descripcion=def_dir.descripcion,
        critico=def_dir.critico,
        existe_previo=existe_previo,
        existe_actual=existe_actual,
        creado_ahora=creado_ahora,
        es_directorio=es_directorio,
        legible=legible,
        escribible=escribible,
        prueba_escritura_ok=escritura_ok,
        prueba_lectura_ok=lectura_ok,
        prueba_borrado_ok=borrado_ok,
        espacio_libre_bytes=libre,
        espacio_total_bytes=total,
        error=error_msg,
    )


def evaluar_estado_general(resultados: List[ResultadoVerificacionDirectorio]) -> str:
    """Determina si la estructura esta lista, degradada o con fallos criticos."""
    for res in resultados:
        operativo = (
            res.existe_actual
            and res.es_directorio
            and res.legible
            and res.escribible
            and res.prueba_escritura_ok
            and res.prueba_lectura_ok
            and res.prueba_borrado_ok
        )
        if not operativo and res.critico:
            return "error_critico"

    for res in resultados:
        operativo = (
            res.existe_actual
            and res.es_directorio
            and res.legible
            and res.escribible
            and res.prueba_escritura_ok
            and res.prueba_lectura_ok
            and res.prueba_borrado_ok
        )
        if not operativo and not res.critico:
            return "degradado"

    return "listo"


def construir_manifiesto_estructura() -> Dict[str, Any]:
    """Genera un manifiesto descriptivo de la estructura de carpetas del proyecto."""
    elementos = []
    for item in CATALOGO_DIRECTORIOS:
        elementos.append(
            {
                "clave": item.clave,
                "ruta": str(item.ruta),
                "relativa_a_base": (
                    str(item.ruta.relative_to(BASE_DIR))
                    if item.ruta != BASE_DIR
                    else "."
                ),
                "descripcion": item.descripcion,
                "critico": item.critico,
                "limpiar_en_mantenimiento": item.limpiar_en_mantenimiento,
            }
        )
    return {
        "proyecto": PROYECTO_NOMBRE,
        "etapa": ETAPA_ACTUAL,
        "base_dir": str(BASE_DIR),
        "total_directorios": len(elementos),
        "directorios": elementos,
    }


def guardar_json_atomico(archivo_destino: Path, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Escribe un JSON en disco usando archivo temporal y reemplazo seguro."""
    archivo_destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = archivo_destino.parent / f".{archivo_destino.name}.{os.getpid()}.tmp"
    contenido = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"

    with _LOCK_ESTADO:
        temporal.write_text(contenido, encoding="utf-8")
        temporal.replace(archivo_destino)

    return {
        "archivo": str(archivo_destino),
        "bytes": archivo_destino.stat().st_size,
        "sha256": calcular_sha256_archivo(archivo_destino),
        "guardado_utc": obtener_timestamp_utc(),
    }


def construir_resumen_etapa_1(
    resultados_dirs: Optional[List[ResultadoVerificacionDirectorio]] = None,
) -> ResumenEtapa1:
    """Construye la estructura completa de diagnostico de la Etapa 1."""
    lista_resultados = (
        resultados_dirs
        if resultados_dirs is not None
        else [verificar_directorio_definido(defn) for defn in CATALOGO_DIRECTORIOS]
    )
    estado_general = evaluar_estado_general(lista_resultados)
    bloque_actual = ((ETAPA_ACTUAL - 1) // ETAPAS_POR_BLOQUE) + 1
    posicion_en_bloque = ((ETAPA_ACTUAL - 1) % ETAPAS_POR_BLOQUE) + 1

    return ResumenEtapa1(
        proyecto=PROYECTO_NOMBRE,
        codigo_interno=PROYECTO_CODIGO_INTERNO,
        version=PROYECTO_VERSION,
        arquitectura=ARQUITECTURA_NOMBRE,
        etapa_actual=ETAPA_ACTUAL,
        total_etapas_plan=TOTAL_ETAPAS_PLAN,
        bloque_actual=bloque_actual,
        posicion_en_bloque=posicion_en_bloque,
        estado_general=estado_general,
        generado_utc=obtener_timestamp_utc(),
        uptime_segundos=obtener_uptime_segundos(),
        entorno=recolectar_info_entorno(),
        directorios=[asdict(r) for r in lista_resultados],
        archivos_sistema={
            "manifiesto_json": str(MANIFEST_FILE),
            "snapshot_json": str(SNAPSHOT_FILE),
            "reporte_salud_json": str(HEALTH_REPORT_FILE),
            "log_arranque": str(BOOT_LOG_FILE),
            "log_auditoria": str(AUDIT_LOG_FILE),
        },
        siguiente_etapa={
            "etapa": ETAPA_ACTUAL + 1,
            "objetivo": "Base de datos ligera, identificadores y normalizacion inicial",
            "estado_preparacion": "pendiente_de_orden",
        },
    )


def limpiar_directorios_temporales() -> Dict[str, Any]:
    """Limpia archivos internos dentro de carpetas marcadas como temporales/cache."""
    eliminados: List[str] = []
    errores: List[Dict[str, str]] = []

    for defn in CATALOGO_DIRECTORIOS:
        if not defn.limpiar_en_mantenimiento or not defn.ruta.exists():
            continue
        try:
            for entrada in defn.ruta.iterdir():
                try:
                    if entrada.is_dir():
                        shutil.rmtree(entrada)
                    else:
                        entrada.unlink()
                    eliminados.append(str(entrada))
                except OSError as exc:
                    errores.append({"ruta": str(entrada), "error": str(exc)})
        except OSError as exc:
            errores.append({"ruta": str(defn.ruta), "error": str(exc)})

    escribir_auditoria(
        accion="LIMPIEZA_TEMPORALES",
        detalle=f"Elementos eliminados: {len(eliminados)}, errores: {len(errores)}",
        metadatos={"eliminados_count": len(eliminados), "errores_count": len(errores)},
    )

    return {
        "limpiado_utc": obtener_timestamp_utc(),
        "elementos_eliminados": eliminados,
        "total_eliminados": len(eliminados),
        "errores": errores,
    }


def crear_respaldo_snapshot_etapa_1() -> Dict[str, Any]:
    """Guarda una copia fechada del snapshot actual de la Etapa 1 en backups/."""
    BACKUPS_DIR.mkdir(parents=True, exist_ok=True)
    sello = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    archivo_backup = BACKUPS_DIR / f"etapa_1_snapshot_{sello}.json"

    resumen = construir_resumen_etapa_1()
    datos_backup = {
        "respaldo_creado_utc": obtener_timestamp_utc(),
        "etapa": ETAPA_ACTUAL,
        "resumen": asdict(resumen),
    }
    meta = guardar_json_atomico(archivo_backup, datos_backup)
    escribir_auditoria(
        accion="RESPALDO_SNAPSHOT",
        detalle=f"Respaldo generado en {archivo_backup.name}",
        metadatos=meta,
    )
    return meta


def inicializar_etapa_1() -> Dict[str, Any]:
    """Ejecuta la inicializacion completa de la Etapa 1 y persiste artefactos."""
    resultados_dirs = [verificar_directorio_definido(defn) for defn in CATALOGO_DIRECTORIOS]
    resumen = construir_resumen_etapa_1(resultados_dirs)
    resumen_dict = asdict(resumen)

    manifiesto = construir_manifiesto_estructura()
    info_manifiesto = guardar_json_atomico(MANIFEST_FILE, manifiesto)
    info_snapshot = guardar_json_atomico(SNAPSHOT_FILE, resumen_dict)
    info_salud = guardar_json_atomico(
        HEALTH_REPORT_FILE,
        {
            "etapa": ETAPA_ACTUAL,
            "estado_general": resumen.estado_general,
            "generado_utc": resumen.generado_utc,
            "entorno": resumen.entorno,
            "directorios_ok": sum(
                1
                for r in resultados_dirs
                if r.existe_actual and r.escribible and r.prueba_escritura_ok
            ),
            "directorios_total": len(resultados_dirs),
        },
    )

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_ACTUAL} inicializada con estado '{resumen.estado_general}' "
            f"({len(resultados_dirs)} directorios revisados)."
        ),
        nivel="INFO" if resumen.estado_general == "listo" else "WARN",
        categoria="INICIALIZACION",
        metadatos={
            "estado_general": resumen.estado_general,
            "snapshot_sha256": info_snapshot.get("sha256"),
        },
    )

    return {
        "resumen": resumen_dict,
        "artefactos": {
            "manifiesto": info_manifiesto,
            "snapshot": info_snapshot,
            "salud": info_salud,
        },
    }


ESTADO_ETAPA_1: Dict[str, Any] = inicializar_etapa_1()


# ==============================================================================
# APLICACION FLASK Y RUTAS DE DIAGNOSTICO DE LA ETAPA 1
# ==============================================================================

app = Flask(__name__)
app.config["JSON_SORT_KEYS"] = False


def _responder_json(payload: Dict[str, Any], codigo_http: int = 200):
    """Helper uniforme para respuestas JSON de la Etapa 1."""
    respuesta = jsonify(payload)
    respuesta.status_code = codigo_http
    return respuesta


@app.before_request
def _antes_de_peticion():
    """Registra trazas ligeras de peticion cuando se solicita en cabecera o query."""
    if request.args.get("traza") == "1":
        escribir_evento_log(
            mensaje=f"Peticion {request.method} en {request.path}",
            nivel="DEBUG",
            categoria="HTTP",
            metadatos={"remote_addr": request.remote_addr or "local"},
        )


@app.errorhandler(404)
def _error_404(error):
    return _responder_json(
        {
            "estado": "error",
            "codigo": 404,
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Ruta no encontrada en la Etapa 1.",
            "ruta_solicitada": request.path,
            "rutas_disponibles": [
                "/",
                "/salud",
                "/etapa-1",
                "/etapa-1/manifiesto",
                "/etapa-1/verificar",
                "/etapa-1/respaldar",
                "/etapa-1/limpiar-tmp",
                "/etapa-1/logs",
            ],
        },
        codigo_http=404,
    )


@app.errorhandler(405)
def _error_405(error):
    return _responder_json(
        {
            "estado": "error",
            "codigo": 405,
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Metodo HTTP no permitido para esta ruta.",
            "ruta_solicitada": request.path,
            "metodo": request.method,
        },
        codigo_http=405,
    )


@app.errorhandler(Exception)
def _error_interno(error: Exception):
    escribir_evento_log(
        mensaje=f"Error no controlado en ruta {request.path}: {error}",
        nivel="ERROR",
        categoria="EXCEPCION",
    )
    return _responder_json(
        {
            "estado": "error",
            "codigo": 500,
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Error interno en la Etapa 1.",
            "detalle": str(error),
        },
        codigo_http=500,
    )


@app.route("/", methods=["GET"])
def ruta_raiz():
    """Punto de entrada principal de la Etapa 1."""
    resumen = ESTADO_ETAPA_1.get("resumen", {})
    return _responder_json(
        {
            "estado": "ok",
            "proyecto": PROYECTO_NOMBRE,
            "codigo_interno": PROYECTO_CODIGO_INTERNO,
            "version": PROYECTO_VERSION,
            "arquitectura": ARQUITECTURA_NOMBRE,
            "etapa_activa": ETAPA_ACTUAL,
            "estado_estructura": resumen.get("estado_general", "desconocido"),
            "uptime_segundos": obtener_uptime_segundos(),
            "rutas_disponibles": [
                "/",
                "/salud",
                "/etapa-1",
                "/etapa-1/manifiesto",
                "/etapa-1/verificar",
                "/etapa-1/respaldar",
                "/etapa-1/limpiar-tmp",
                "/etapa-1/logs",
            ],
        }
    )


@app.route("/salud", methods=["GET"])
def ruta_salud():
    """Chequeo rapido de salud para plataformas y pruebas."""
    resumen_actual = construir_resumen_etapa_1()
    codigo_http = 200 if resumen_actual.estado_general != "error_critico" else 503
    return _responder_json(
        {
            "estado": "ok" if codigo_http == 200 else "error",
            "estado_estructura": resumen_actual.estado_general,
            "etapa": ETAPA_ACTUAL,
            "timestamp_utc": obtener_timestamp_utc(),
            "uptime_segundos": resumen_actual.uptime_segundos,
        },
        codigo_http=codigo_http,
    )


@app.route("/etapa-1", methods=["GET"])
def ruta_etapa_1():
    """Retorna el estado y diagnostico detallado de la Etapa 1."""
    resumen_actual = construir_resumen_etapa_1()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "resumen": asdict(resumen_actual),
            "artefactos_iniciales": ESTADO_ETAPA_1.get("artefactos", {}),
        }
    )


@app.route("/etapa-1/manifiesto", methods=["GET"])
def ruta_manifiesto_etapa_1():
    """Devuelve el manifiesto de directorios configurados para C-Pro-Fractal."""
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "manifiesto": construir_manifiesto_estructura(),
        }
    )


@app.route("/etapa-1/verificar", methods=["GET", "POST"])
def ruta_verificar_etapa_1():
    """Revalida carpetas y permisos, actualiza el snapshot y registra auditoria."""
    nota = ""
    if request.method == "POST":
        cuerpo = request.get_json(silent=True)
        if isinstance(cuerpo, dict):
            nota = str(cuerpo.get("nota", "")).strip()
    elif request.args.get("nota"):
        nota = str(request.args.get("nota", "")).strip()

    resultados = [verificar_directorio_definido(defn) for defn in CATALOGO_DIRECTORIOS]
    resumen = construir_resumen_etapa_1(resultados)
    resumen_dict = asdict(resumen)
    info_snapshot = guardar_json_atomico(SNAPSHOT_FILE, resumen_dict)

    with _LOCK_ESTADO:
        ESTADO_ETAPA_1["resumen"] = resumen_dict
        ESTADO_ETAPA_1["artefactos"]["snapshot"] = info_snapshot

    escribir_auditoria(
        accion="VERIFICACION_ESTRUCTURA",
        detalle=f"Estado resultante: {resumen.estado_general}",
        metadatos={"nota": nota or None, "snapshot_sha256": info_snapshot.get("sha256")},
    )

    codigo_http = 200 if resumen.estado_general != "error_critico" else 503
    return _responder_json(
        {
            "estado": "ok" if codigo_http == 200 else "error",
            "etapa": ETAPA_ACTUAL,
            "verificado_utc": obtener_timestamp_utc(),
            "nota": nota or None,
            "snapshot": info_snapshot,
            "resumen": resumen_dict,
        },
        codigo_http=codigo_http,
    )


@app.route("/etapa-1/respaldar", methods=["POST", "GET"])
def ruta_respaldar_etapa_1():
    """Crea un respaldo del snapshot de la Etapa 1 en la carpeta backups/."""
    meta = crear_respaldo_snapshot_etapa_1()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Respaldo de Etapa 1 generado correctamente.",
            "respaldo": meta,
        }
    )


@app.route("/etapa-1/limpiar-tmp", methods=["POST", "GET"])
def ruta_limpiar_tmp_etapa_1():
    """Limpia carpetas temporales y de cache no criticas."""
    resultado = limpiar_directorios_temporales()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "resultado": resultado,
        }
    )


@app.route("/etapa-1/logs", methods=["GET"])
def ruta_logs_etapa_1():
    """Consulta lineas de los archivos de log de la Etapa 1."""
    tipo = request.args.get("tipo", "arranque").strip().lower()
    limite = request.args.get("lineas", str(DEFAULT_LINEAS_CONSULTA))
    nivel = request.args.get("nivel")

    archivo = AUDIT_LOG_FILE if tipo in ("auditoria", "audit") else BOOT_LOG_FILE
    lectura = leer_lineas_log(archivo_log=archivo, limite=limite, nivel_filtro=nivel)

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "tipo_log": "auditoria" if archivo == AUDIT_LOG_FILE else "arranque",
            "consulta": lectura,
        }
    )

import hashlib
import re
import sqlite3
import unicodedata
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Tuple

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 2: BASE DE DATOS LIGERA SQLITE, NORMALIZACION Y HUELLAS
# ==============================================================================
# Modulo de la Etapa 2 del motor C-Pro-Fractal.
# Esta seccion esta pensada para insertarse ARRIBA del bloque
# `if __name__ == "__main__":` de `app.py` (sin repetir `if __name__`).
# Responsabilidades de esta etapa:
#   1. Inicializar y mantener una base SQLite ligera (con modo WAL y timeout)
#      dentro de `DATA_DIR` para guardar bloques unicos, esqueletos y variables.
#   2. Normalizar textos de entrada (limpieza de espacios, Unicode, minusculas
#      controladas y variantes canonicas) de forma determinista.
#   3. Generar huellas criptograficas (SHA-256 / BLAKE2b) tanto de texto
#      canonico como de estructura para detectar repeticiones exactas o base.
#   4. Registrar y consultar bloques en SQLite con conteo de frecuencia y
#      metricas de ahorro de reprocesamiento.
#   5. Exponer rutas HTTP `/etapa-2`, `/etapa-2/normalizar`, `/etapa-2/ingestar`
#      y `/etapa-2/bloques` integradas con el registro y auditoria de la Etapa 1.
# ==============================================================================

ETAPA_SEGUNDA: int = 2
DB_FILE_ETAPA_2: Path = DATA_DIR / "c_pro_fractal_etapa2.sqlite3"
DB_TIMEOUT_SEGUNDOS: float = 15.0
MAX_TEXTO_ENTRADA_CHARS: int = 250_000
MAX_BLOQUES_CONSULTA: int = 200
DEFAULT_BLOQUES_CONSULTA: int = 25

_LOCK_DB_ETAPA_2 = threading.RLock()


@dataclass
class ResultadoNormalizacion:
    texto_original: str
    texto_limpio: str
    texto_canonico: str
    longitud_original: int
    longitud_canonica: int
    lineas_originales: int
    lineas_utiles: int
    huella_exacta: str
    huella_canonica: str
    huella_estructura: str
    tokens_muestra: List[str] = field(default_factory=list)


@dataclass
class RegistroBloqueSQLite:
    id: int
    huella_canonica: str
    huella_exacta: str
    huella_estructura: str
    origen: str
    etiqueta: str
    texto_canonico: str
    longitud_chars: int
    frecuencia_uso: int
    ahorro_estimado_chars: int
    creado_utc: str
    actualizado_utc: str


@dataclass
class ResultadoIngestaEtapa2:
    estado: str
    es_repetido_canonico: bool
    es_repetido_exacto: bool
    bloque_id: int
    frecuencia_actual: int
    ahorro_acumulado_chars: int
    normalizacion: Dict[str, Any]
    persistido_en: str


# ==============================================================================
# UTILIDADES DE CONEXION Y ESQUEMA SQLITE (MODO LIGERO + WAL)
# ==============================================================================

def _abrir_conexion_sqlite_etapa2() -> sqlite3.Connection:
    """Abre una conexion SQLite configurada para estabilidad y bajo consumo."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_2),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa2(conn: sqlite3.Connection) -> None:
    """Crea tablas e indices de la Etapa 2 si aun no existen."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bloques_memoria (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            huella_canonica TEXT NOT NULL UNIQUE,
            huella_exacta TEXT NOT NULL,
            huella_estructura TEXT NOT NULL,
            origen TEXT NOT NULL DEFAULT 'general',
            etiqueta TEXT NOT NULL DEFAULT 'sin_etiqueta',
            texto_canonico TEXT NOT NULL,
            longitud_chars INTEGER NOT NULL DEFAULT 0,
            frecuencia_uso INTEGER NOT NULL DEFAULT 1,
            ahorro_estimado_chars INTEGER NOT NULL DEFAULT 0,
            creado_utc TEXT NOT NULL,
            actualizado_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS eventos_ingesta_etapa2 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            bloque_id INTEGER NOT NULL,
            huella_canonica TEXT NOT NULL,
            fue_repetido INTEGER NOT NULL DEFAULT 0,
            origen TEXT NOT NULL DEFAULT 'general',
            registrado_utc TEXT NOT NULL,
            FOREIGN KEY (bloque_id) REFERENCES bloques_memoria(id)
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_bloques_huella_canonica
        ON bloques_memoria (huella_canonica);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_bloques_huella_estructura
        ON bloques_memoria (huella_estructura);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_bloques_frecuencia
        ON bloques_memoria (frecuencia_uso DESC, id DESC);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_eventos_bloque_id
        ON eventos_ingesta_etapa2 (bloque_id);
        """
    )
    conn.commit()


def inicializar_base_etapa_2() -> Dict[str, Any]:
    """Inicializa la base SQLite de la Etapa 2 y devuelve su diagnostico."""
    with _LOCK_DB_ETAPA_2:
        conn = _abrir_conexion_sqlite_etapa2()
        try:
            _crear_esquema_sqlite_etapa2(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_bloques = conn.execute(
                "SELECT COUNT(*) FROM bloques_memoria;"
            ).fetchone()[0]
            total_eventos = conn.execute(
                "SELECT COUNT(*) FROM eventos_ingesta_etapa2;"
            ).fetchone()[0]
        finally:
            conn.close()

    info = {
        "etapa": ETAPA_SEGUNDA,
        "archivo_db": str(DB_FILE_ETAPA_2),
        "existe_db": DB_FILE_ETAPA_2.exists(),
        "tamano_bytes": DB_FILE_ETAPA_2.stat().st_size if DB_FILE_ETAPA_2.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "total_bloques_unicos": int(total_bloques),
        "total_eventos_ingesta": int(total_eventos),
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_SEGUNDA} SQLite lista en {DB_FILE_ETAPA_2.name} "
            f"(bloques={info['total_bloques_unicos']}, eventos={info['total_eventos_ingesta']})."
        ),
        nivel="INFO",
        categoria="SQLITE_ETAPA2",
        metadatos=info,
    )
    return info


# ==============================================================================
# NORMALIZACION DETERMINISTA Y GENERACION DE HUELLAS (FINGERPRINTS)
# ==============================================================================

_RE_ESPACIOS_MULTIPLES = re.compile(r"[ \t\f\v]+")
_RE_SALTOS_MULTIPLES = re.compile(r"\n{3,}")
_RE_NUMEROS = re.compile(r"\b\d+(?:[.,]\d+)?\b")
_RE_PUNTUACION_SUAVE = re.compile(r"[^\w\s\n\-_.:/]+", re.UNICODE)


def _sanear_entrada_texto(texto_crudo: Any) -> str:
    """Convierte cualquier entrada a string seguro y recorta excesos extremos."""
    if texto_crudo is None:
        texto = ""
    elif isinstance(texto_crudo, (dict, list)):
        try:
            texto = json.dumps(texto_crudo, ensure_ascii=False, sort_keys=True)
        except (TypeError, ValueError):
            texto = str(texto_crudo)
    else:
        texto = str(texto_crudo)

    texto = texto.replace("\r\n", "\n").replace("\r", "\n").replace("\x00", "")
    if len(texto) > MAX_TEXTO_ENTRADA_CHARS:
        texto = texto[:MAX_TEXTO_ENTRADA_CHARS]
    return texto


def _normalizar_unicode(texto: str) -> str:
    """Aplica normalizacion Unicode NFC para evitar variantes invisibles."""
    return unicodedata.normalize("NFC", texto)


def limpiar_texto_base(texto_crudo: Any) -> str:
    """Limpia espacios redundantes y lineas vacias excesivas conservando estructura."""
    base = _normalizar_unicode(_sanear_entrada_texto(texto_crudo))
    lineas_limpias: List[str] = []
    for linea in base.split("\n"):
        colapsada = _RE_ESPACIOS_MULTIPLES.sub(" ", linea).strip()
        lineas_limpias.append(colapsada)

    unido = "\n".join(lineas_limpias)
    unido = _RE_SALTOS_MULTIPLES.sub("\n\n", unido).strip()
    return unido


def construir_texto_canonico(texto_limpio: str) -> str:
    """Genera una representacion canonica estable para comparacion de repeticiones."""
    canon = texto_limpio.lower()
    canon = _RE_PUNTUACION_SUAVE.sub(" ", canon)
    canon = _RE_ESPACIOS_MULTIPLES.sub(" ", canon)
    canon = _RE_SALTOS_MULTIPLES.sub("\n", canon)
    lineas = [ln.strip() for ln in canon.split("\n") if ln.strip()]
    return "\n".join(lineas)


def construir_patron_esqueleto_base(texto_canonico: str) -> str:
    """Sustituye variables numericas simples por marcador para detectar moldes."""
    if not texto_canonico:
        return ""
    patron = _RE_NUMEROS.sub("<NUM>", texto_canonico)
    patron = _RE_ESPACIOS_MULTIPLES.sub(" ", patron).strip()
    return patron


def _extraer_tokens_muestra(texto_canonico: str, limite: int = 12) -> List[str]:
    """Extrae una muestra ordenada de tokens representativos sin duplicar."""
    if not texto_canonico:
        return []
    vistos = set()
    muestra: List[str] = []
    for token in texto_canonico.replace("\n", " ").split(" "):
        t = token.strip()
        if not t or len(t) < 2:
            continue
        if t not in vistos:
            vistos.add(t)
            muestra.append(t)
            if len(muestra) >= limite:
                break
    return muestra


def analizar_y_normalizar_texto(texto_crudo: Any) -> ResultadoNormalizacion:
    """Ejecuta normalizacion completa y calcula huellas exactas, canonicas y estructurales."""
    texto_original = _sanear_entrada_texto(texto_crudo)
    texto_limpio = limpiar_texto_base(texto_original)
    texto_canonico = construir_texto_canonico(texto_limpio)
    patron_estructura = construir_patron_esqueleto_base(texto_canonico)

    lineas_orig = texto_original.split("\n") if texto_original else []
    lineas_utiles = [ln for ln in texto_canonico.split("\n") if ln.strip()]

    huella_exacta = calcular_sha256_texto(texto_original)
    huella_canonica = calcular_sha256_texto(texto_canonico)
    huella_estructura = calcular_sha256_texto(patron_estructura)

    return ResultadoNormalizacion(
        texto_original=texto_original,
        texto_limpio=texto_limpio,
        texto_canonico=texto_canonico,
        longitud_original=len(texto_original),
        longitud_canonica=len(texto_canonico),
        lineas_originales=len(lineas_orig),
        lineas_utiles=len(lineas_utiles),
        huella_exacta=huella_exacta,
        huella_canonica=huella_canonica,
        huella_estructura=huella_estructura,
        tokens_muestra=_extraer_tokens_muestra(texto_canonico),
    )


# ==============================================================================
# PERSISTENCIA Y CONSULTA DE BLOQUES EN SQLITE (ETAPA 2)
# ==============================================================================

def _fila_a_registro_bloque(fila: sqlite3.Row) -> RegistroBloqueSQLite:
    """Convierte una fila SQLite en un objeto tipado `RegistroBloqueSQLite`."""
    return RegistroBloqueSQLite(
        id=int(fila["id"]),
        huella_canonica=str(fila["huella_canonica"]),
        huella_exacta=str(fila["huella_exacta"]),
        huella_estructura=str(fila["huella_estructura"]),
        origen=str(fila["origen"]),
        etiqueta=str(fila["etiqueta"]),
        texto_canonico=str(fila["texto_canonico"]),
        longitud_chars=int(fila["longitud_chars"]),
        frecuencia_uso=int(fila["frecuencia_uso"]),
        ahorro_estimado_chars=int(fila["ahorro_estimado_chars"]),
        creado_utc=str(fila["creado_utc"]),
        actualizado_utc=str(fila["actualizado_utc"]),
    )


def ingestar_texto_en_sqlite_etapa_2(
    texto_crudo: Any,
    origen: str = "general",
    etiqueta: str = "sin_etiqueta",
) -> ResultadoIngestaEtapa2:
    """Normaliza un texto, detecta repeticiones por huella canonica y actualiza SQLite."""
    normalizado = analizar_y_normalizar_texto(texto_crudo)
    origen_limpio = (str(origen or "general").strip() or "general")[:64]
    etiqueta_limpia = (str(etiqueta or "sin_etiqueta").strip() or "sin_etiqueta")[:64]
    ahora_utc = obtener_timestamp_utc()
    longitud_base = normalizado.longitud_canonica

    with _LOCK_DB_ETAPA_2:
        conn = _abrir_conexion_sqlite_etapa2()
        try:
            _crear_esquema_sqlite_etapa2(conn)
            existente = conn.execute(
                """
                SELECT *
                FROM bloques_memoria
                WHERE huella_canonica = ?
                LIMIT 1;
                """,
                (normalizado.huella_canonica,),
            ).fetchone()

            if existente is not None:
                es_repetido_exacto = str(existente["huella_exacta"]) == normalizado.huella_exacta
                nueva_frecuencia = int(existente["frecuencia_uso"]) + 1
                ahorro_nuevo = int(existente["ahorro_estimado_chars"]) + longitud_base
                bloque_id = int(existente["id"])

                conn.execute(
                    """
                    UPDATE bloques_memoria
                    SET frecuencia_uso = ?,
                        ahorro_estimado_chars = ?,
                        actualizado_utc = ?
                    WHERE id = ?;
                    """,
                    (nueva_frecuencia, ahorro_nuevo, ahora_utc, bloque_id),
                )
                conn.execute(
                    """
                    INSERT INTO eventos_ingesta_etapa2 (
                        bloque_id, huella_canonica, fue_repetido, origen, registrado_utc
                    ) VALUES (?, ?, 1, ?, ?);
                    """,
                    (bloque_id, normalizado.huella_canonica, origen_limpio, ahora_utc),
                )
                conn.commit()

                estado_res = "repetido_exacto" if es_repetido_exacto else "repetido_canonico"
                resultado = ResultadoIngestaEtapa2(
                    estado=estado_res,
                    es_repetido_canonico=True,
                    es_repetido_exacto=es_repetido_exacto,
                    bloque_id=bloque_id,
                    frecuencia_actual=nueva_frecuencia,
                    ahorro_acumulado_chars=ahorro_nuevo,
                    normalizacion=asdict(normalizado),
                    persistido_en=str(DB_FILE_ETAPA_2),
                )
            else:
                cursor = conn.execute(
                    """
                    INSERT INTO bloques_memoria (
                        huella_canonica,
                        huella_exacta,
                        huella_estructura,
                        origen,
                        etiqueta,
                        texto_canonico,
                        longitud_chars,
                        frecuencia_uso,
                        ahorro_estimado_chars,
                        creado_utc,
                        actualizado_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 0, ?, ?);
                    """,
                    (
                        normalizado.huella_canonica,
                        normalizado.huella_exacta,
                        normalizado.huella_estructura,
                        origen_limpio,
                        etiqueta_limpia,
                        normalizado.texto_canonico,
                        longitud_base,
                        ahora_utc,
                        ahora_utc,
                    ),
                )
                bloque_id = int(cursor.lastrowid)
                conn.execute(
                    """
                    INSERT INTO eventos_ingesta_etapa2 (
                        bloque_id, huella_canonica, fue_repetido, origen, registrado_utc
                    ) VALUES (?, ?, 0, ?, ?);
                    """,
                    (bloque_id, normalizado.huella_canonica, origen_limpio, ahora_utc),
                )
                conn.commit()

                resultado = ResultadoIngestaEtapa2(
                    estado="nuevo_registrado",
                    es_repetido_canonico=False,
                    es_repetido_exacto=False,
                    bloque_id=bloque_id,
                    frecuencia_actual=1,
                    ahorro_acumulado_chars=0,
                    normalizacion=asdict(normalizado),
                    persistido_en=str(DB_FILE_ETAPA_2),
                )
        finally:
            conn.close()

    escribir_evento_log(
        mensaje=(
            f"Ingesta Etapa 2 estado='{resultado.estado}' bloque_id={resultado.bloque_id} "
            f"freq={resultado.frecuencia_actual} ahorro_chars={resultado.ahorro_acumulado_chars}"
        ),
        nivel="INFO",
        categoria="INGESTA_ETAPA2",
        metadatos={
            "bloque_id": resultado.bloque_id,
            "estado": resultado.estado,
            "huella_canonica": normalizado.huella_canonica[:16],
            "origen": origen_limpio,
        },
    )
    return resultado


def listar_bloques_etapa_2(
    limite: int = DEFAULT_BLOQUES_CONSULTA,
    origen_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Consulta bloques registrados en SQLite y devuelve metricas agregadas."""
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_BLOQUES_CONSULTA,
        minimo=1,
        maximo=MAX_BLOQUES_CONSULTA,
    )
    origen_limpio = str(origen_filtro).strip() if origen_filtro else ""

    with _LOCK_DB_ETAPA_2:
        conn = _abrir_conexion_sqlite_etapa2()
        try:
            _crear_esquema_sqlite_etapa2(conn)
            if origen_limpio:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM bloques_memoria
                    WHERE origen = ?
                    ORDER BY frecuencia_uso DESC, id DESC
                    LIMIT ?;
                    """,
                    (origen_limpio, limite_seguro),
                ).fetchall()
                resumen_fila = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_bloques,
                        COALESCE(SUM(frecuencia_uso), 0) AS suma_frecuencias,
                        COALESCE(SUM(ahorro_estimado_chars), 0) AS suma_ahorro_chars
                    FROM bloques_memoria
                    WHERE origen = ?;
                    """,
                    (origen_limpio,),
                ).fetchone()
            else:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM bloques_memoria
                    ORDER BY frecuencia_uso DESC, id DESC
                    LIMIT ?;
                    """,
                    (limite_seguro,),
                ).fetchall()
                resumen_fila = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_bloques,
                        COALESCE(SUM(frecuencia_uso), 0) AS suma_frecuencias,
                        COALESCE(SUM(ahorro_estimado_chars), 0) AS suma_ahorro_chars
                    FROM bloques_memoria;
                    """,
                ).fetchone()
        finally:
            conn.close()

    bloques = [asdict(_fila_a_registro_bloque(f)) for f in filas]
    return {
        "etapa": ETAPA_SEGUNDA,
        "archivo_db": str(DB_FILE_ETAPA_2),
        "filtro_origen": origen_limpio or None,
        "limite_solicitado": limite_seguro,
        "total_bloques_en_base": int(resumen_fila["total_bloques"]),
        "suma_frecuencias_uso": int(resumen_fila["suma_frecuencias"]),
        "suma_ahorro_estimado_chars": int(resumen_fila["suma_ahorro_chars"]),
        "bloques_devueltos": len(bloques),
        "bloques": bloques,
    }


ESTADO_ETAPA_2: Dict[str, Any] = inicializar_base_etapa_2()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 2
# ==============================================================================

@app.route("/etapa-2", methods=["GET"])
def ruta_etapa_2():
    """Devuelve el estado de la base SQLite y resumen de la Etapa 2."""
    resumen = inicializar_base_etapa_2()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEGUNDA,
            "base_datos": resumen,
            "rutas_etapa_2": [
                "/etapa-2",
                "/etapa-2/normalizar",
                "/etapa-2/ingestar",
                "/etapa-2/bloques",
            ],
        }
    )


@app.route("/etapa-2/normalizar", methods=["POST", "GET"])
def ruta_normalizar_etapa_2():
    """Normaliza un texto y calcula sus huellas sin modificar la base SQLite."""
    texto = ""
    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            texto = datos.get("texto", "")
        elif request.form and "texto" in request.form:
            texto = request.form.get("texto", "")
        elif request.data:
            texto = request.data.decode("utf-8", errors="replace")
    else:
        texto = request.args.get("texto", "")

    resultado = analizar_y_normalizar_texto(texto)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEGUNDA,
            "normalizacion": asdict(resultado),
        }
    )


@app.route("/etapa-2/ingestar", methods=["POST", "GET"])
def ruta_ingestar_etapa_2():
    """Normaliza e ingesta un texto en SQLite detectando repeticiones canonicas."""
    texto = ""
    origen = "api"
    etiqueta = "ingesta_etapa2"

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            texto = datos.get("texto", "")
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "ingesta_etapa2"))
        elif request.form and "texto" in request.form:
            texto = request.form.get("texto", "")
            origen = str(request.form.get("origen", "form"))
            etiqueta = str(request.form.get("etiqueta", "ingesta_etapa2"))
        elif request.data:
            texto = request.data.decode("utf-8", errors="replace")
    else:
        texto = request.args.get("texto", "")
        origen = str(request.args.get("origen", "query"))
        etiqueta = str(request.args.get("etiqueta", "ingesta_etapa2"))

    if not str(texto or "").strip():
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_SEGUNDA,
                "mensaje": "Debes enviar un campo 'texto' no vacio para ingestar.",
            },
            codigo_http=400,
        )

    ingesta = ingestar_texto_en_sqlite_etapa_2(
        texto_crudo=texto,
        origen=origen,
        etiqueta=etiqueta,
    )
    escribir_auditoria(
        accion="INGESTA_BLOQUE_ETAPA2",
        detalle=f"Estado={ingesta.estado}, bloque_id={ingesta.bloque_id}, freq={ingesta.frecuencia_actual}",
        metadatos={
            "bloque_id": ingesta.bloque_id,
            "estado": ingesta.estado,
            "origen": origen,
        },
    )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEGUNDA,
            "ingesta": asdict(ingesta),
        }
    )


@app.route("/etapa-2/bloques", methods=["GET"])
def ruta_bloques_etapa_2():
    """Lista los bloques almacenados en SQLite para la Etapa 2."""
    limite = request.args.get("limite", str(DEFAULT_BLOQUES_CONSULTA))
    origen = request.args.get("origen")
    listado = listar_bloques_etapa_2(limite=limite, origen_filtro=origen)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEGUNDA,
            "consulta": listado,
        }
    )
from collections import deque

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 3: EXTRACCION DE ESQUELETOS LOGICOS Y VARIABLES
# ==============================================================================
# Modulo de la Etapa 3 del motor C-Pro-Fractal.
# Disenado para insertarse ARRIBA del bloque `if __name__ == "__main__":`
# de `app.py` (sin repetir `if __name__`).
#
# Responsabilidades de esta etapa:
#   1. Analizar textos normalizados o crudos y separar su ESQUELETO LOGICO
#      reutilizable (plantilla estructural) de las VARIABLES cambiantes
#      (numeros, fechas, montos, identificadores, correos, URLs, codigos).
#   2. Generar una firma estructural fractal (huella del esqueleto y huella
#      combinada de esqueleto + variables) para detectar patrones conocidos
#      aunque cambien los datos puntuales.
#   3. Persistir esqueletos y variantes en SQLite (tablas `esqueletos_fractales`
#      y `instancias_esqueleto`) con conteo de reutilizacion y ahorro
#      estimado de recomputo.
#   4. Ensamblar o reconstruir contenido a partir de un esqueleto guardado
#      inyectando variables nuevas o previas.
#   5. Exponer rutas HTTP `/etapa-3`, `/etapa-3/extraer`, `/etapa-3/ensamblar`
#      y `/etapa-3/esqueletos` integradas con el log y auditoria base.
# ==============================================================================

ETAPA_TERCERA: int = 3
DB_FILE_ETAPA_3: Path = DATA_DIR / "c_pro_fractal_etapa3.sqlite3"
MAX_VARIABLES_POR_TEXTO: int = 500
MAX_ESQUELETOS_CONSULTA: int = 200
DEFAULT_ESQUELETOS_CONSULTA: int = 25
MAX_HISTORIAL_RECIENTE_ETAPA_3: int = 100

_LOCK_DB_ETAPA_3 = threading.RLock()
_HISTORIAL_RECIENTE_ETAPA_3: deque = deque(maxlen=MAX_HISTORIAL_RECIENTE_ETAPA_3)


@dataclass
class VariableExtraida:
    slot: str
    tipo_variable: str
    valor_original: str
    valor_normalizado: str
    posicion_inicio: int
    posicion_fin: int


@dataclass
class ResultadoExtraccionEsqueleto:
    texto_fuente: str
    texto_limpio: str
    esqueleto_texto: str
    esqueleto_canonico: str
    huella_esqueleto: str
    huella_instancia: str
    total_variables: int
    resumen_tipos: Dict[str, int]
    variables: List[Dict[str, Any]]
    mapa_valores: Dict[str, str]


@dataclass
class RegistroEsqueletoSQLite:
    id: int
    huella_esqueleto: str
    esqueleto_texto: str
    esqueleto_canonico: str
    origen: str
    etiqueta: str
    cantidad_slots: int
    total_variables_acumuladas: int
    veces_coincidio: int
    veces_ensamblado: int
    ahorro_chars_estimado: int
    creado_utc: str
    actualizado_utc: str


@dataclass
class ResultadoProcesamientoEsqueleto:
    estado: str
    esqueleto_ya_existia: bool
    instancia_repetida: bool
    esqueleto_id: int
    instancia_id: int
    veces_coincidio: int
    ahorro_chars_esqueleto: int
    extraccion: Dict[str, Any]
    persistido_en: str


@dataclass
class ResultadoEnsamblajeEsqueleto:
    esqueleto_id: int
    huella_esqueleto: str
    esqueleto_base: str
    variables_aplicadas: Dict[str, str]
    slots_faltantes: List[str]
    texto_ensamblado: str
    huella_resultado: str
    ensamblado_utc: str


# ==============================================================================
# PATRONES Y EXTRACTOR DETERMINISTA DE VARIABLES + ESQUELETOS
# ==============================================================================

_RE_EMAIL = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_RE_URL = re.compile(r"\bhttps?://[^\s<>\"']+\b", re.IGNORECASE)
_RE_FECHA_ISO = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:?\d{2})?)?\b")
_RE_FECHA_LAT = re.compile(r"\b\d{1,2}[/-]\d{1,2}[/-]\d{2,4}\b")
_RE_MONTO_O_NUMERO = re.compile(
    r"(?:[$€£¥]|USD|EUR|VES|Bs\.?)\s*\d[\d.,]*|\b\d+(?:[.,]\d+)?%?\b",
    re.IGNORECASE,
)
_RE_CODIGO_ALFA = re.compile(r"\b(?=[A-Za-z0-9_-]*\d)(?=[A-Za-z0-9_-]*[A-Za-z])[A-Za-z0-9_-]{4,}\b")
_RE_COMILLAS = re.compile(r"\"([^\"]{1,120})\"|'([^']{1,120})'")

_REGLAS_EXTRACCION_ORDENADAS: List[Tuple[str, re.Pattern]] = [
    ("URL", _RE_URL),
    ("CORREO", _RE_EMAIL),
    ("FECHA", _RE_FECHA_ISO),
    ("FECHA", _RE_FECHA_LAT),
    ("CODIGO", _RE_CODIGO_ALFA),
    ("CIFRA", _RE_MONTO_O_NUMERO),
    ("TEXTO_ENTRE_COMILLAS", _RE_COMILLAS),
]


def _rangos_se_solapan(
    inicio: int,
    fin: int,
    ocupados: List[Tuple[int, int]],
) -> bool:
    """Verifica si un rango [inicio, fin) se superpone con rangos ya capturados."""
    for a, b in ocupados:
        if inicio < b and fin > a:
            return True
    return False


def _extraer_candidatos_variables(texto: str) -> List[Tuple[int, int, str, str]]:
    """Detecta segmentos variables no solapados ordenados por posicion en texto."""
    candidatos: List[Tuple[int, int, str, str]] = []
    rangos_tomados: List[Tuple[int, int]] = []

    for tipo_var, patron in _REGLAS_EXTRACCION_ORDENADAS:
        for match in patron.finditer(texto):
            inicio, fin = match.span()
            if inicio >= fin:
                continue
            if _rangos_se_solapan(inicio, fin, rangos_tomados):
                continue

            if tipo_var == "TEXTO_ENTRE_COMILLAS":
                grupo_1 = match.group(1)
                grupo_2 = match.group(2)
                valor_crudo = grupo_1 if grupo_1 is not None else (grupo_2 or match.group(0))
            else:
                valor_crudo = match.group(0)

            valor_limpio = limpiar_texto_base(valor_crudo)
            if not valor_limpio:
                continue

            rangos_tomados.append((inicio, fin))
            candidatos.append((inicio, fin, tipo_var, valor_limpio))
            if len(candidatos) >= MAX_VARIABLES_POR_TEXTO:
                break
        if len(candidatos) >= MAX_VARIABLES_POR_TEXTO:
            break

    candidatos.sort(key=lambda item: item[0])
    return candidatos


def extraer_esqueleto_y_variables(texto_crudo: Any) -> ResultadoExtraccionEsqueleto:
    """Separa un texto en su esqueleto logico (con slots {{VAR_n}}) y variables."""
    texto_limpio = limpiar_texto_base(texto_crudo)
    if not texto_limpio:
        huella_esq = calcular_sha256_texto("")
        huella_inst = calcular_sha256_texto("::")
        return ResultadoExtraccionEsqueleto(
            texto_fuente=_sanear_entrada_texto(texto_crudo),
            texto_limpio="",
            esqueleto_texto="",
            esqueleto_canonico="",
            huella_esqueleto=huella_esq,
            huella_instancia=huella_inst,
            total_variables=0,
            resumen_tipos={},
            variables=[],
            mapa_valores={},
        )

    candidatos = _extraer_candidatos_variables(texto_limpio)
    conteo_por_tipo: Dict[str, int] = {}
    variables_obj: List[VariableExtraida] = []
    mapa_valores: Dict[str, str] = {}

    partes_esqueleto: List[str] = []
    cursor = 0

    for indice, (inicio, fin, tipo_var, valor_limpio) in enumerate(candidatos, start=1):
        conteo_por_tipo[tipo_var] = conteo_por_tipo.get(tipo_var, 0) + 1
        slot_nombre = f"{{{{{tipo_var}_{indice}}}}}"

        if cursor < inicio:
            partes_esqueleto.append(texto_limpio[cursor:inicio])
        partes_esqueleto.append(slot_nombre)
        cursor = fin

        var_item = VariableExtraida(
            slot=slot_nombre,
            tipo_variable=tipo_var,
            valor_original=texto_limpio[inicio:fin],
            valor_normalizado=valor_limpio,
            posicion_inicio=inicio,
            posicion_fin=fin,
        )
        variables_obj.append(var_item)
        mapa_valores[slot_nombre] = valor_limpio

    if cursor < len(texto_limpio):
        partes_esqueleto.append(texto_limpio[cursor:])

    esqueleto_texto = limpiar_texto_base("".join(partes_esqueleto))
    esqueleto_canonico = _construir_esqueleto_canonico_conservando_slots(esqueleto_texto)

    huella_esqueleto = calcular_sha256_texto(esqueleto_canonico)
    firma_variables = json.dumps(mapa_valores, ensure_ascii=False, sort_keys=True)
    huella_instancia = calcular_sha256_texto(f"{huella_esqueleto}::{firma_variables}")

    return ResultadoExtraccionEsqueleto(
        texto_fuente=_sanear_entrada_texto(texto_crudo),
        texto_limpio=texto_limpio,
        esqueleto_texto=esqueleto_texto,
        esqueleto_canonico=esqueleto_canonico,
        huella_esqueleto=huella_esqueleto,
        huella_instancia=huella_instancia,
        total_variables=len(variables_obj),
        resumen_tipos=conteo_por_tipo,
        variables=[asdict(v) for v in variables_obj],
        mapa_valores=mapa_valores,
    )


def _construir_esqueleto_canonico_conservando_slots(esqueleto_texto: str) -> str:
    """Normaliza minusculas y espacios en el esqueleto sin alterar {{SLOT_N}}."""
    if not esqueleto_texto:
        return ""
    protegidos: Dict[str, str] = {}
    patron_slot = re.compile(r"\{\{[A-Z0-9_]+\}\}")

    def _reemplazar_token(match: re.Match) -> str:
        clave = f"__CPFSLOT_{len(protegidos)}__"
        protegidos[clave] = match.group(0)
        return f" {clave} "

    temporal = patron_slot.sub(_reemplazar_token, esqueleto_texto)
    canon = construir_texto_canonico(temporal)

    for clave, slot_real in protegidos.items():
        canon = re.sub(
            re.escape(clave.lower()),
            slot_real,
            canon,
            flags=re.IGNORECASE,
        )

    canon = _RE_ESPACIOS_MULTIPLES.sub(" ", canon).strip()
    return canon


def ensamblar_desde_esqueleto(
    esqueleto_texto: str,
    variables_entrada: Optional[Dict[str, Any]] = None,
    variables_por_defecto: Optional[Dict[str, str]] = None,
) -> ResultadoEnsamblajeEsqueleto:
    """Inyecta variables en un esqueleto logico y reporta slots faltantes."""
    base_esq = str(esqueleto_texto or "")
    valores_base: Dict[str, str] = dict(variables_por_defecto or {})
    entradas_dict = variables_entrada if isinstance(variables_entrada, dict) else {}

    for clave, valor in entradas_dict.items():
        clave_str = str(clave).strip()
        if not clave_str:
            continue
        slot_formateado = (
            clave_str
            if (clave_str.startswith("{{") and clave_str.endswith("}}"))
            else f"{{{{{clave_str.upper()}}}}}"
        )
        valores_base[slot_formateado] = str(valor if valor is not None else "")

    slots_detectados = re.findall(r"\{\{[A-Z0-9_]+\}\}", base_esq)
    slots_faltantes: List[str] = []
    variables_aplicadas: Dict[str, str] = {}

    resultado_texto = base_esq
    for slot in slots_detectados:
        if slot in valores_base and valores_base[slot] != "":
            valor_inyectado = valores_base[slot]
            variables_aplicadas[slot] = valor_inyectado
            resultado_texto = resultado_texto.replace(slot, valor_inyectado, 1)
        else:
            if slot not in slots_faltantes:
                slots_faltantes.append(slot)

    texto_final = limpiar_texto_base(resultado_texto)
    return ResultadoEnsamblajeEsqueleto(
        esqueleto_id=0,
        huella_esqueleto=calcular_sha256_texto(
            _construir_esqueleto_canonico_conservando_slots(base_esq)
        ),
        esqueleto_base=base_esq,
        variables_aplicadas=variables_aplicadas,
        slots_faltantes=slots_faltantes,
        texto_ensamblado=texto_final,
        huella_resultado=calcular_sha256_texto(texto_final),
        ensamblado_utc=obtener_timestamp_utc(),
    )


# ==============================================================================
# PERSISTENCIA Y CONSULTA DE ESQUELETOS EN SQLITE (ETAPA 3)
# ==============================================================================

def _abrir_conexion_sqlite_etapa3() -> sqlite3.Connection:
    """Abre una conexion SQLite dedicada a esqueletos fractales en modo WAL."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_3),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa3(conn: sqlite3.Connection) -> None:
    """Crea tablas e indices de esqueletos fractales e instancias de variables."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS esqueletos_fractales (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            huella_esqueleto TEXT NOT NULL UNIQUE,
            esqueleto_texto TEXT NOT NULL,
            esqueleto_canonico TEXT NOT NULL,
            origen TEXT NOT NULL DEFAULT 'general',
            etiqueta TEXT NOT NULL DEFAULT 'sin_etiqueta',
            cantidad_slots INTEGER NOT NULL DEFAULT 0,
            total_variables_acumuladas INTEGER NOT NULL DEFAULT 0,
            veces_coincidio INTEGER NOT NULL DEFAULT 1,
            veces_ensamblado INTEGER NOT NULL DEFAULT 0,
            ahorro_chars_estimado INTEGER NOT NULL DEFAULT 0,
            creado_utc TEXT NOT NULL,
            actualizado_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS instancias_esqueleto (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            esqueleto_id INTEGER NOT NULL,
            huella_instancia TEXT NOT NULL,
            variables_json TEXT NOT NULL,
            total_variables INTEGER NOT NULL DEFAULT 0,
            origen TEXT NOT NULL DEFAULT 'general',
            registrado_utc TEXT NOT NULL,
            FOREIGN KEY (esqueleto_id) REFERENCES esqueletos_fractales(id)
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_esqueletos_huella
        ON esqueletos_fractales (huella_esqueleto);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_esqueletos_coincidencias
        ON esqueletos_fractales (veces_coincidio DESC, id DESC);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_instancias_esqueleto_id
        ON instancias_esqueleto (esqueleto_id);
        """
    )
    conn.commit()


def inicializar_base_etapa_3() -> Dict[str, Any]:
    """Inicializa la base SQLite de la Etapa 3 y devuelve su estado."""
    with _LOCK_DB_ETAPA_3:
        conn = _abrir_conexion_sqlite_etapa3()
        try:
            _crear_esquema_sqlite_etapa3(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_esqueletos = conn.execute(
                "SELECT COUNT(*) FROM esqueletos_fractales;"
            ).fetchone()[0]
            total_instancias = conn.execute(
                "SELECT COUNT(*) FROM instancias_esqueleto;"
            ).fetchone()[0]
        finally:
            conn.close()

    info = {
        "etapa": ETAPA_TERCERA,
        "archivo_db": str(DB_FILE_ETAPA_3),
        "existe_db": DB_FILE_ETAPA_3.exists(),
        "tamano_bytes": DB_FILE_ETAPA_3.stat().st_size if DB_FILE_ETAPA_3.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "total_esqueletos_unicos": int(total_esqueletos),
        "total_instancias_registradas": int(total_instancias),
        "historial_en_memoria": len(_HISTORIAL_RECIENTE_ETAPA_3),
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_TERCERA} esqueleto-SQLite lista en {DB_FILE_ETAPA_3.name} "
            f"(esqueletos={info['total_esqueletos_unicos']}, instancias={info['total_instancias_registradas']})."
        ),
        nivel="INFO",
        categoria="ESQUELETOS_ETAPA3",
        metadatos=info,
    )
    return info


def _fila_a_registro_esqueleto(fila: sqlite3.Row) -> RegistroEsqueletoSQLite:
    """Convierte una fila SQLite de `esqueletos_fractales` en dataclass."""
    return RegistroEsqueletoSQLite(
        id=int(fila["id"]),
        huella_esqueleto=str(fila["huella_esqueleto"]),
        esqueleto_texto=str(fila["esqueleto_texto"]),
        esqueleto_canonico=str(fila["esqueleto_canonico"]),
        origen=str(fila["origen"]),
        etiqueta=str(fila["etiqueta"]),
        cantidad_slots=int(fila["cantidad_slots"]),
        total_variables_acumuladas=int(fila["total_variables_acumuladas"]),
        veces_coincidio=int(fila["veces_coincidio"]),
        veces_ensamblado=int(fila["veces_ensamblado"]),
        ahorro_chars_estimado=int(fila["ahorro_chars_estimado"]),
        creado_utc=str(fila["creado_utc"]),
        actualizado_utc=str(fila["actualizado_utc"]),
    )


def registrar_extraccion_esqueleto_etapa_3(
    texto_crudo: Any,
    origen: str = "general",
    etiqueta: str = "esqueleto_etapa3",
) -> ResultadoProcesamientoEsqueleto:
    """Extrae esqueleto + variables y persiste en SQLite reutilizando esqueletos."""
    extraccion = extraer_esqueleto_y_variables(texto_crudo)
    origen_limpio = (str(origen or "general").strip() or "general")[:64]
    etiqueta_limpia = (str(etiqueta or "esqueleto_etapa3").strip() or "esqueleto_etapa3")[:64]
    ahora_utc = obtener_timestamp_utc()
    longitud_esqueleto = len(extraccion.esqueleto_canonico)
    vars_json = json.dumps(extraccion.mapa_valores, ensure_ascii=False, sort_keys=True)

    with _LOCK_DB_ETAPA_3:
        conn = _abrir_conexion_sqlite_etapa3()
        try:
            _crear_esquema_sqlite_etapa3(conn)
            existente = conn.execute(
                """
                SELECT *
                FROM esqueletos_fractales
                WHERE huella_esqueleto = ?
                LIMIT 1;
                """,
                (extraccion.huella_esqueleto,),
            ).fetchone()

            if existente is not None:
                esqueleto_id = int(existente["id"])
                veces_prev = int(existente["veces_coincidio"])
                veces_nuevo = veces_prev + 1
                vars_acum = int(existente["total_variables_acumuladas"]) + extraccion.total_variables
                ahorro_nuevo = int(existente["ahorro_chars_estimado"]) + longitud_esqueleto

                instancia_previa = conn.execute(
                    """
                    SELECT id
                    FROM instancias_esqueleto
                    WHERE esqueleto_id = ? AND huella_instancia = ?
                    LIMIT 1;
                    """,
                    (esqueleto_id, extraccion.huella_instancia),
                ).fetchone()
                instancia_repetida = instancia_previa is not None

                conn.execute(
                    """
                    UPDATE esqueletos_fractales
                    SET veces_coincidio = ?,
                        total_variables_acumuladas = ?,
                        ahorro_chars_estimado = ?,
                        actualizado_utc = ?
                    WHERE id = ?;
                    """,
                    (veces_nuevo, vars_acum, ahorro_nuevo, ahora_utc, esqueleto_id),
                )
                cursor_inst = conn.execute(
                    """
                    INSERT INTO instancias_esqueleto (
                        esqueleto_id, huella_instancia, variables_json,
                        total_variables, origen, registrado_utc
                    ) VALUES (?, ?, ?, ?, ?, ?);
                    """,
                    (
                        esqueleto_id,
                        extraccion.huella_instancia,
                        vars_json,
                        extraccion.total_variables,
                        origen_limpio,
                        ahora_utc,
                    ),
                )
                instancia_id = int(cursor_inst.lastrowid)
                conn.commit()

                estado_final = (
                    "instancia_identica"
                    if instancia_repetida
                    else "esqueleto_reutilizado_variables_nuevas"
                )
                resultado = ResultadoProcesamientoEsqueleto(
                    estado=estado_final,
                    esqueleto_ya_existia=True,
                    instancia_repetida=instancia_repetida,
                    esqueleto_id=esqueleto_id,
                    instancia_id=instancia_id,
                    veces_coincidio=veces_nuevo,
                    ahorro_chars_esqueleto=ahorro_nuevo,
                    extraccion=asdict(extraccion),
                    persistido_en=str(DB_FILE_ETAPA_3),
                )
            else:
                cursor_esq = conn.execute(
                    """
                    INSERT INTO esqueletos_fractales (
                        huella_esqueleto,
                        esqueleto_texto,
                        esqueleto_canonico,
                        origen,
                        etiqueta,
                        cantidad_slots,
                        total_variables_acumuladas,
                        veces_coincidio,
                        veces_ensamblado,
                        ahorro_chars_estimado,
                        creado_utc,
                        actualizado_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 0, 0, ?, ?);
                    """,
                    (
                        extraccion.huella_esqueleto,
                        extraccion.esqueleto_texto,
                        extraccion.esqueleto_canonico,
                        origen_limpio,
                        etiqueta_limpia,
                        extraccion.total_variables,
                        extraccion.total_variables,
                        ahora_utc,
                        ahora_utc,
                    ),
                )
                esqueleto_id = int(cursor_esq.lastrowid)
                cursor_inst = conn.execute(
                    """
                    INSERT INTO instancias_esqueleto (
                        esqueleto_id, huella_instancia, variables_json,
                        total_variables, origen, registrado_utc
                    ) VALUES (?, ?, ?, ?, ?, ?);
                    """,
                    (
                        esqueleto_id,
                        extraccion.huella_instancia,
                        vars_json,
                        extraccion.total_variables,
                        origen_limpio,
                        ahora_utc,
                    ),
                )
                instancia_id = int(cursor_inst.lastrowid)
                conn.commit()

                resultado = ResultadoProcesamientoEsqueleto(
                    estado="esqueleto_nuevo_creado",
                    esqueleto_ya_existia=False,
                    instancia_repetida=False,
                    esqueleto_id=esqueleto_id,
                    instancia_id=instancia_id,
                    veces_coincidio=1,
                    ahorro_chars_esqueleto=0,
                    extraccion=asdict(extraccion),
                    persistido_en=str(DB_FILE_ETAPA_3),
                )
        finally:
            conn.close()

    _HISTORIAL_RECIENTE_ETAPA_3.append(
        {
            "registrado_utc": ahora_utc,
            "estado": resultado.estado,
            "esqueleto_id": resultado.esqueleto_id,
            "instancia_id": resultado.instancia_id,
            "huella_esqueleto": extraccion.huella_esqueleto[:16],
            "total_variables": extraccion.total_variables,
        }
    )

    escribir_evento_log(
        mensaje=(
            f"Etapa 3 estado='{resultado.estado}' esqueleto_id={resultado.esqueleto_id} "
            f"vars={extraccion.total_variables} ahorro_chars={resultado.ahorro_chars_esqueleto}"
        ),
        nivel="INFO",
        categoria="EXTRACCION_ETAPA3",
        metadatos={
            "esqueleto_id": resultado.esqueleto_id,
            "estado": resultado.estado,
            "origen": origen_limpio,
        },
    )
    return resultado


def listar_esqueletos_etapa_3(
    limite: int = DEFAULT_ESQUELETOS_CONSULTA,
    origen_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Consulta esqueletos fractales registrados y metricas de reutilizacion."""
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_ESQUELETOS_CONSULTA,
        minimo=1,
        maximo=MAX_ESQUELETOS_CONSULTA,
    )
    origen_limpio = str(origen_filtro).strip() if origen_filtro else ""

    with _LOCK_DB_ETAPA_3:
        conn = _abrir_conexion_sqlite_etapa3()
        try:
            _crear_esquema_sqlite_etapa3(conn)
            if origen_limpio:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM esqueletos_fractales
                    WHERE origen = ?
                    ORDER BY veces_coincidio DESC, id DESC
                    LIMIT ?;
                    """,
                    (origen_limpio, limite_seguro),
                ).fetchall()
                resumen = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_esqueletos,
                        COALESCE(SUM(veces_coincidio), 0) AS suma_coincidencias,
                        COALESCE(SUM(veces_ensamblado), 0) AS suma_ensamblajes,
                        COALESCE(SUM(ahorro_chars_estimado), 0) AS suma_ahorro_chars
                    FROM esqueletos_fractales
                    WHERE origen = ?;
                    """,
                    (origen_limpio,),
                ).fetchone()
            else:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM esqueletos_fractales
                    ORDER BY veces_coincidio DESC, id DESC
                    LIMIT ?;
                    """,
                    (limite_seguro,),
                ).fetchall()
                resumen = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_esqueletos,
                        COALESCE(SUM(veces_coincidio), 0) AS suma_coincidencias,
                        COALESCE(SUM(veces_ensamblado), 0) AS suma_ensamblajes,
                        COALESCE(SUM(ahorro_chars_estimado), 0) AS suma_ahorro_chars
                    FROM esqueletos_fractales;
                    """,
                ).fetchone()
        finally:
            conn.close()

    esqueletos = [asdict(_fila_a_registro_esqueleto(f)) for f in filas]
    return {
        "etapa": ETAPA_TERCERA,
        "archivo_db": str(DB_FILE_ETAPA_3),
        "filtro_origen": origen_limpio or None,
        "limite_solicitado": limite_seguro,
        "total_esqueletos_en_base": int(resumen["total_esqueletos"]),
        "suma_coincidencias": int(resumen["suma_coincidencias"]),
        "suma_ensamblajes": int(resumen["suma_ensamblajes"]),
        "suma_ahorro_chars_estimado": int(resumen["suma_ahorro_chars"]),
        "esqueletos_devueltos": len(esqueletos),
        "esqueletos": esqueletos,
    }


def ensamblar_por_id_o_huella_etapa_3(
    esqueleto_id: Optional[int] = None,
    huella_esqueleto: Optional[str] = None,
    variables_entrada: Optional[Dict[str, Any]] = None,
) -> Optional[ResultadoEnsamblajeEsqueleto]:
    """Busca un esqueleto guardado en SQLite, inyecta variables y actualiza contador."""
    huella_limpia = str(huella_esqueleto or "").strip().lower()
    if esqueleto_id is None and not huella_limpia:
        return None

    with _LOCK_DB_ETAPA_3:
        conn = _abrir_conexion_sqlite_etapa3()
        try:
            _crear_esquema_sqlite_etapa3(conn)
            if esqueleto_id is not None:
                fila = conn.execute(
                    "SELECT * FROM esqueletos_fractales WHERE id = ? LIMIT 1;",
                    (int(esqueleto_id),),
                ).fetchone()
            else:
                fila = conn.execute(
                    "SELECT * FROM esqueletos_fractales WHERE huella_esqueleto = ? LIMIT 1;",
                    (huella_limpia,),
                ).fetchone()

            if fila is None:
                return None

            ultima_inst = conn.execute(
                """
                SELECT variables_json
                FROM instancias_esqueleto
                WHERE esqueleto_id = ?
                ORDER BY id DESC
                LIMIT 1;
                """,
                (int(fila["id"]),),
            ).fetchone()

            vars_previas: Dict[str, str] = {}
            if ultima_inst is not None:
                try:
                    cargado = json.loads(ultima_inst["variables_json"])
                    if isinstance(cargado, dict):
                        vars_previas = {str(k): str(v) for k, v in cargado.items()}
                except (TypeError, ValueError):
                    vars_previas = {}

            ensamblado = ensamblar_desde_esqueleto(
                esqueleto_texto=str(fila["esqueleto_texto"]),
                variables_entrada=variables_entrada,
                variables_por_defecto=vars_previas,
            )
            ensamblado.esqueleto_id = int(fila["id"])

            conn.execute(
                """
                UPDATE esqueletos_fractales
                SET veces_ensamblado = veces_ensamblado + 1,
                    actualizado_utc = ?
                WHERE id = ?;
                """,
                (obtener_timestamp_utc(), int(fila["id"])),
            )
            conn.commit()
            return ensamblado
        finally:
            conn.close()


ESTADO_ETAPA_3: Dict[str, Any] = inicializar_base_etapa_3()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 3
# ==============================================================================

@app.route("/etapa-3", methods=["GET"])
def ruta_etapa_3():
    """Devuelve el estado de esqueletos fractales e instancias de la Etapa 3."""
    info_base = inicializar_base_etapa_3()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_TERCERA,
            "base_esqueletos": info_base,
            "historial_reciente": list(_HISTORIAL_RECIENTE_ETAPA_3)[-15:],
            "rutas_etapa_3": [
                "/etapa-3",
                "/etapa-3/extraer",
                "/etapa-3/ensamblar",
                "/etapa-3/esqueletos",
            ],
        }
    )


@app.route("/etapa-3/extraer", methods=["POST", "GET"])
def ruta_extraer_etapa_3():
    """Extrae esqueleto y variables; si se pasa persistir=1 guarda en SQLite."""
    texto = ""
    origen = "api"
    etiqueta = "extraccion_etapa3"
    persistir = True

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            texto = datos.get("texto", "")
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "extraccion_etapa3"))
            if "persistir" in datos:
                persistir = bool(datos.get("persistir"))
        elif request.form and "texto" in request.form:
            texto = request.form.get("texto", "")
            origen = str(request.form.get("origen", "form"))
        elif request.data:
            texto = request.data.decode("utf-8", errors="replace")
    else:
        texto = request.args.get("texto", "")
        origen = str(request.args.get("origen", "query"))
        persistir = str(request.args.get("persistir", "1")).strip().lower() not in (
            "0",
            "false",
            "no",
        )

    if not str(texto or "").strip():
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_TERCERA,
                "mensaje": "Debes enviar un campo 'texto' no vacio para extraer esqueleto.",
            },
            codigo_http=400,
        )

    if persistir:
        procesado = registrar_extraccion_esqueleto_etapa_3(
            texto_crudo=texto,
            origen=origen,
            etiqueta=etiqueta,
        )
        escribir_auditoria(
            accion="EXTRACCION_ESQUELETO_ETAPA3",
            detalle=(
                f"Estado={procesado.estado}, esqueleto_id={procesado.esqueleto_id}, "
                f"veces_coincidio={procesado.veces_coincidio}"
            ),
            metadatos={
                "esqueleto_id": procesado.esqueleto_id,
                "instancia_id": procesado.instancia_id,
                "estado": procesado.estado,
            },
        )
        return _responder_json(
            {
                "estado": "ok",
                "etapa": ETAPA_TERCERA,
                "persistido": True,
                "resultado": asdict(procesado),
            }
        )

    extraccion_pura = extraer_esqueleto_y_variables(texto)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_TERCERA,
            "persistido": False,
            "extraccion": asdict(extraccion_pura),
        }
    )


@app.route("/etapa-3/ensamblar", methods=["POST", "GET"])
def ruta_ensamblar_etapa_3():
    """Ensambla texto inyectando variables en un esqueleto guardado o enviado."""
    esqueleto_id_raw = None
    huella_esq = None
    esqueleto_directo = None
    variables_dict: Dict[str, Any] = {}

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            esqueleto_id_raw = datos.get("esqueleto_id")
            huella_esq = datos.get("huella_esqueleto")
            esqueleto_directo = datos.get("esqueleto")
            if isinstance(datos.get("variables"), dict):
                variables_dict = datos.get("variables")
    else:
        esqueleto_id_raw = request.args.get("esqueleto_id")
        huella_esq = request.args.get("huella_esqueleto")
        esqueleto_directo = request.args.get("esqueleto")

    if esqueleto_directo:
        ensamblado = ensamblar_desde_esqueleto(
            esqueleto_texto=str(esqueleto_directo),
            variables_entrada=variables_dict,
        )
        return _responder_json(
            {
                "estado": "ok",
                "etapa": ETAPA_TERCERA,
                "fuente": "esqueleto_directo",
                "ensamblaje": asdict(ensamblado),
            }
        )

    id_entero: Optional[int] = None
    if esqueleto_id_raw is not None and str(esqueleto_id_raw).strip() != "":
        id_entero = parsear_entero_seguro(esqueleto_id_raw, defecto=-1, minimo=1)
        if id_entero == -1:
            return _responder_json(
                {
                    "estado": "error",
                    "codigo": 400,
                    "etapa": ETAPA_TERCERA,
                    "mensaje": "El parametro 'esqueleto_id' debe ser un entero positivo.",
                },
                codigo_http=400,
            )

    ensamblado_db = ensamblar_por_id_o_huella_etapa_3(
        esqueleto_id=id_entero,
        huella_esqueleto=str(huella_esq or ""),
        variables_entrada=variables_dict,
    )
    if ensamblado_db is None:
        return _responder_json(
            {
                "estado": "error",
                "codigo": 404,
                "etapa": ETAPA_TERCERA,
                "mensaje": "No se encontro el esqueleto solicitado en SQLite.",
            },
            codigo_http=404,
        )

    escribir_auditoria(
        accion="ENSAMBLAJE_ESQUELETO_ETAPA3",
        detalle=(
            f"Esqueleto_id={ensamblado_db.esqueleto_id}, "
            f"slots_faltantes={len(ensamblado_db.slots_faltantes)}"
        ),
        metadatos={
            "esqueleto_id": ensamblado_db.esqueleto_id,
            "huella_resultado": ensamblado_db.huella_resultado[:16],
        },
    )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_TERCERA,
            "fuente": "sqlite_esqueletos_fractales",
            "ensamblaje": asdict(ensamblado_db),
        }
    )


@app.route("/etapa-3/esqueletos", methods=["GET"])
def ruta_esqueletos_etapa_3():
    """Lista los esqueletos fractales registrados y sus metricas de ahorro."""
    limite = request.args.get("limite", str(DEFAULT_ESQUELETOS_CONSULTA))
    origen = request.args.get("origen")
    listado = listar_esqueletos_etapa_3(limite=limite, origen_filtro=origen)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_TERCERA,
            "consulta": listado,
        }
    )
from collections import Counter
import math

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 4: ENRUTAMIENTO RACM (COSTO / ESFUERZO ADAPTATIVO)
# ==============================================================================
# Modulo de la Etapa 4 del motor C-Pro-Fractal.
# Disenado para insertarse ARRIBA del bloque `if __name__ == "__main__":`
# de `app.py` (sin repetir `if __name__`).
#
# Responsabilidades de esta etapa:
#   1. Evaluar cada entrada entrante (texto, bloque o esqueleto) y estimar
#      su complejidad estructural, longitud y carga de computo potencial.
#   2. Ejecutar el enrutamiento adaptativo por costo/esfuerzo (RACM) para
#      decidir la ruta optima:
#        - RUTA_CERO_RECOMPUTO: coincidencia exacta o canonica ya resuelta.
#        - RUTA_ENSAMBLAJE_FRACTAL: esqueleto conocido; solo se inyectan
#          variables y se ahorra reprocesamiento estructural.
#        - RUTA_ABSTRACCION_NUEVA: patron nuevo; se extrae esqueleto, se
#          persiste en memoria fractal y se aprende para futuras entradas.
#        - RUTA_CHUNK_LIGERO: entrada extensa o densa; se segmenta en trozos
#          manejables para proteger memoria (ideal para instancias de 512 MB).
#   3. Registrar decisiones de enrutamiento en SQLite (`decisiones_racm`) y
#      calcular metricas de ahorro de esfuerzo/computo acumulado.
#   4. Exponer rutas HTTP `/etapa-4`, `/etapa-4/enrutar`, `/etapa-4/decisiones`
#      y `/etapa-4/simular-lote` integradas con etapas 1, 2 y 3.
# ==============================================================================

ETAPA_CUARTA: int = 4
DB_FILE_ETAPA_4: Path = DATA_DIR / "c_pro_fractal_etapa4.sqlite3"
MAX_DECISIONES_CONSULTA: int = 200
DEFAULT_DECISIONES_CONSULTA: int = 25
MAX_LOTE_ENTRADAS: int = 50
UMBRAL_CHARS_CHUNK_LIGERO: int = 4_000
TAMANO_CHUNK_RECOMENDADO: int = 1_500

RUTA_CERO_RECOMPUTO: str = "RUTA_CERO_RECOMPUTO"
RUTA_ENSAMBLAJE_FRACTAL: str = "RUTA_ENSAMBLAJE_FRACTAL"
RUTA_ABSTRACCION_NUEVA: str = "RUTA_ABSTRACCION_NUEVA"
RUTA_CHUNK_LIGERO: str = "RUTA_CHUNK_LIGERO"

_LOCK_DB_ETAPA_4 = threading.RLock()


@dataclass
class EvaluacionEsfuerzoEntrada:
    longitud_chars: int
    longitud_canonica: int
    total_palabras: int
    palabras_unicas: int
    densidad_lexica: float
    total_variables_detectadas: int
    proporcion_variables: float
    puntaje_complejidad: float
    es_entrada_extensa: bool
    chunks_sugeridos: int
    costo_bruto_estimado: float
    costo_enrutado_estimado: float
    ahorro_esfuerzo_porcentaje: float


@dataclass
class DecisionEnrutamientoRACM:
    ruta_elegida: str
    motivo: str
    prioridad: int
    confianza: float
    coincidio_canonico_etapa2: bool
    coincidio_esqueleto_etapa3: bool
    bloque_id_etapa2: Optional[int]
    esqueleto_id_etapa3: Optional[int]
    huella_canonica: str
    huella_esqueleto: str
    evaluacion: Dict[str, Any]
    persistido_en: str
    decision_id: int = 0
    registrado_utc: str = ""


@dataclass
class RegistroDecisionSQLite:
    id: int
    ruta_elegida: str
    motivo: str
    prioridad: int
    confianza: float
    origen: str
    etiqueta: str
    huella_canonica: str
    huella_esqueleto: str
    longitud_chars: int
    puntaje_complejidad: float
    ahorro_esfuerzo_pct: float
    registrado_utc: str


# ==============================================================================
# EVALUACION DE COMPLEJIDAD Y COSTO / ESFUERZO (RACM)
# ==============================================================================

def _calcular_densidad_lexica(texto_canonico: str) -> Tuple[int, int, float]:
    """Calcula total de palabras, palabras unicas y relacion unicidad/total."""
    if not texto_canonico:
        return 0, 0, 0.0
    tokens = [tok for tok in texto_canonico.replace("\n", " ").split(" ") if tok.strip()]
    total = len(tokens)
    if total == 0:
        return 0, 0, 0.0
    unicas = len(set(tokens))
    densidad = round(min(1.0, max(0.0, unicas / total)), 4)
    return total, unicas, densidad


def _estimar_chunks_necesarios(longitud_chars: int) -> int:
    """Estima la cantidad de fragmentos seguros para evitar picos de memoria."""
    if longitud_chars <= UMBRAL_CHARS_CHUNK_LIGERO:
        return 1
    return max(2, int(math.ceil(longitud_chars / float(TAMANO_CHUNK_RECOMENDADO))))


def evaluar_esfuerzo_entrada(
    texto_crudo: Any,
    extraccion: Optional[ResultadoExtraccionEsqueleto] = None,
    coincidio_canonico: bool = False,
    coincidio_esqueleto: bool = False,
) -> EvaluacionEsfuerzoEntrada:
    """Calcula metricas de esfuerzo bruto vs esfuerzo enrutado por RACM."""
    norm = analizar_y_normalizar_texto(texto_crudo)
    ext = extraccion if extraccion is not None else extraer_esqueleto_y_variables(norm.texto_limpio)

    total_palabras, palabras_unicas, densidad = _calcular_densidad_lexica(norm.texto_canonico)
    long_chars = norm.longitud_original
    long_canon = norm.longitud_canonica
    total_vars = ext.total_variables

    proporcion_vars = round(
        min(1.0, (total_vars / max(1, total_palabras))) if total_palabras > 0 else 0.0,
        4,
    )
    es_extensa = long_chars > UMBRAL_CHARS_CHUNK_LIGERO
    chunks_sugeridos = _estimar_chunks_necesarios(long_chars)

    # Puntaje de complejidad normalizado entre 0.0 y 100.0
    factor_longitud = min(40.0, (long_canon / 250.0) * 10.0)
    factor_lexico = densidad * 25.0
    factor_variables = min(20.0, total_vars * 2.5)
    factor_extension = 15.0 if es_extensa else 0.0
    puntaje = round(
        min(100.0, max(1.0, factor_longitud + factor_lexico + factor_variables + factor_extension)),
        2,
    )

    # Costo bruto simulado (unidades arbitrarias de esfuerzo de procesamiento)
    costo_bruto = round(max(1.0, (long_canon / 100.0) + (total_vars * 0.75) + (chunks_sugeridos * 1.2)), 3)

    if coincidio_canonico:
        factor_ahorro = 0.92
    elif coincidio_esqueleto:
        factor_ahorro = 0.72
    elif es_extensa:
        factor_ahorro = 0.35
    else:
        factor_ahorro = 0.15

    costo_enrutado = round(max(0.05, costo_bruto * (1.0 - factor_ahorro)), 3)
    ahorro_pct = round(
        max(0.0, min(99.0, ((costo_bruto - costo_enrutado) / costo_bruto) * 100.0)),
        2,
    )

    return EvaluacionEsfuerzoEntrada(
        longitud_chars=long_chars,
        longitud_canonica=long_canon,
        total_palabras=total_palabras,
        palabras_unicas=palabras_unicas,
        densidad_lexica=densidad,
        total_variables_detectadas=total_vars,
        proporcion_variables=proporcion_vars,
        puntaje_complejidad=puntaje,
        es_entrada_extensa=es_extensa,
        chunks_sugeridos=chunks_sugeridos,
        costo_bruto_estimado=costo_bruto,
        costo_enrutado_estimado=costo_enrutado,
        ahorro_esfuerzo_porcentaje=ahorro_pct,
    )


def _consultar_coincidencia_canonica_etapa2(huella_canonica: str) -> Optional[int]:
    """Verifica si una huella canonica ya existe en la base de la Etapa 2."""
    if not huella_canonica or not DB_FILE_ETAPA_2.exists():
        return None
    with _LOCK_DB_ETAPA_2:
        conn = _abrir_conexion_sqlite_etapa2()
        try:
            _crear_esquema_sqlite_etapa2(conn)
            fila = conn.execute(
                "SELECT id FROM bloques_memoria WHERE huella_canonica = ? LIMIT 1;",
                (huella_canonica,),
            ).fetchone()
            return int(fila["id"]) if fila is not None else None
        finally:
            conn.close()


def _consultar_coincidencia_esqueleto_etapa3(huella_esqueleto: str) -> Optional[int]:
    """Verifica si una huella de esqueleto ya existe en la base de la Etapa 3."""
    if not huella_esqueleto or not DB_FILE_ETAPA_3.exists():
        return None
    with _LOCK_DB_ETAPA_3:
        conn = _abrir_conexion_sqlite_etapa3()
        try:
            _crear_esquema_sqlite_etapa3(conn)
            fila = conn.execute(
                "SELECT id FROM esqueletos_fractales WHERE huella_esqueleto = ? LIMIT 1;",
                (huella_esqueleto,),
            ).fetchone()
            return int(fila["id"]) if fila is not None else None
        finally:
            conn.close()


# ==============================================================================
# PERSISTENCIA Y CONSULTA DE DECISIONES RACM EN SQLITE (ETAPA 4)
# ==============================================================================

def _abrir_conexion_sqlite_etapa4() -> sqlite3.Connection:
    """Abre una conexion SQLite dedicada a decisiones RACM en modo WAL."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_4),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa4(conn: sqlite3.Connection) -> None:
    """Crea tabla e indices para registrar decisiones de enrutamiento RACM."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS decisiones_racm (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ruta_elegida TEXT NOT NULL,
            motivo TEXT NOT NULL,
            prioridad INTEGER NOT NULL DEFAULT 1,
            confianza REAL NOT NULL DEFAULT 0.5,
            origen TEXT NOT NULL DEFAULT 'general',
            etiqueta TEXT NOT NULL DEFAULT 'enrutamiento_etapa4',
            huella_canonica TEXT NOT NULL,
            huella_esqueleto TEXT NOT NULL,
            longitud_chars INTEGER NOT NULL DEFAULT 0,
            puntaje_complejidad REAL NOT NULL DEFAULT 0.0,
            ahorro_esfuerzo_pct REAL NOT NULL DEFAULT 0.0,
            payload_json TEXT NOT NULL,
            registrado_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_decisiones_ruta
        ON decisiones_racm (ruta_elegida, id DESC);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_decisiones_huella_canonica
        ON decisiones_racm (huella_canonica);
        """
    )
    conn.commit()


def inicializar_base_etapa_4() -> Dict[str, Any]:
    """Inicializa la base SQLite de la Etapa 4 y devuelve su resumen."""
    with _LOCK_DB_ETAPA_4:
        conn = _abrir_conexion_sqlite_etapa4()
        try:
            _crear_esquema_sqlite_etapa4(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_decisiones = conn.execute(
                "SELECT COUNT(*) FROM decisiones_racm;"
            ).fetchone()[0]
            filas_rutas = conn.execute(
                """
                SELECT ruta_elegida, COUNT(*) AS cantidad
                FROM decisiones_racm
                GROUP BY ruta_elegida;
                """
            ).fetchall()
        finally:
            conn.close()

    conteo_rutas = {str(f["ruta_elegida"]): int(f["cantidad"]) for f in filas_rutas}
    info = {
        "etapa": ETAPA_CUARTA,
        "archivo_db": str(DB_FILE_ETAPA_4),
        "existe_db": DB_FILE_ETAPA_4.exists(),
        "tamano_bytes": DB_FILE_ETAPA_4.stat().st_size if DB_FILE_ETAPA_4.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "total_decisiones_registradas": int(total_decisiones),
        "conteo_por_ruta": conteo_rutas,
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_CUARTA} RACM SQLite lista en {DB_FILE_ETAPA_4.name} "
            f"(decisiones={info['total_decisiones_registradas']})."
        ),
        nivel="INFO",
        categoria="RACM_ETAPA4",
        metadatos=info,
    )
    return info


def enrutar_entrada_racm(
    texto_crudo: Any,
    origen: str = "general",
    etiqueta: str = "enrutamiento_etapa4",
    persistir_en_etapas_previas: bool = True,
) -> DecisionEnrutamientoRACM:
    """Evalua una entrada, elige la ruta RACM optima y persiste la decision."""
    norm = analizar_y_normalizar_texto(texto_crudo)
    ext = extraer_esqueleto_y_variables(norm.texto_limpio)

    bloque_id = _consultar_coincidencia_canonica_etapa2(norm.huella_canonica)
    esqueleto_id = _consultar_coincidencia_esqueleto_etapa3(ext.huella_esqueleto)

    coincidio_canonico = bloque_id is not None
    coincidio_esqueleto = esqueleto_id is not None

    evaluacion = evaluar_esfuerzo_entrada(
        texto_crudo=norm.texto_limpio,
        extraccion=ext,
        coincidio_canonico=coincidio_canonico,
        coincidio_esqueleto=coincidio_esqueleto,
    )

    if coincidio_canonico:
        ruta_elegida = RUTA_CERO_RECOMPUTO
        motivo = "Contenido canonico ya registrado en memoria; se evita reprocesar."
        prioridad = 1
        confianza = 0.99
    elif coincidio_esqueleto:
        ruta_elegida = RUTA_ENSAMBLAJE_FRACTAL
        motivo = "Esqueleto fractal coincidente; se reutiliza plantilla e inyectan variables."
        prioridad = 2
        confianza = 0.93
    elif evaluacion.es_entrada_extensa:
        ruta_elegida = RUTA_CHUNK_LIGERO
        motivo = (
            f"Entrada extensa ({evaluacion.longitud_chars} chars); se recomienda fragmentar en "
            f"{evaluacion.chunks_sugeridos} chunks para proteger memoria."
        )
        prioridad = 3
        confianza = 0.87
    else:
        ruta_elegida = RUTA_ABSTRACCION_NUEVA
        motivo = "Patron nuevo de tamano ligero; se abstrae esqueleto y guarda en memoria."
        prioridad = 4
        confianza = 0.85

    if persistir_en_etapas_previas and norm.texto_canonico:
        if ruta_elegida == RUTA_CERO_RECOMPUTO:
            res_ing = ingestar_texto_en_sqlite_etapa_2(
                texto_crudo=norm.texto_limpio,
                origen=origen,
                etiqueta=etiqueta,
            )
            bloque_id = res_ing.bloque_id
        elif ruta_elegida == RUTA_ENSAMBLAJE_FRACTAL:
            res_esq = registrar_extraccion_esqueleto_etapa_3(
                texto_crudo=norm.texto_limpio,
                origen=origen,
                etiqueta=etiqueta,
            )
            esqueleto_id = res_esq.esqueleto_id
        elif ruta_elegida == RUTA_ABSTRACCION_NUEVA:
            res_ing = ingestar_texto_en_sqlite_etapa_2(
                texto_crudo=norm.texto_limpio,
                origen=origen,
                etiqueta=etiqueta,
            )
            res_esq = registrar_extraccion_esqueleto_etapa_3(
                texto_crudo=norm.texto_limpio,
                origen=origen,
                etiqueta=etiqueta,
            )
            bloque_id = res_ing.bloque_id
            esqueleto_id = res_esq.esqueleto_id

    ahora_utc = obtener_timestamp_utc()
    origen_limpio = (str(origen or "general").strip() or "general")[:64]
    etiqueta_limpia = (str(etiqueta or "enrutamiento_etapa4").strip() or "enrutamiento_etapa4")[:64]

    eval_dict = asdict(evaluacion)
    payload_resumen = {
        "ruta_elegida": ruta_elegida,
        "motivo": motivo,
        "prioridad": prioridad,
        "confianza": confianza,
        "coincidio_canonico_etapa2": coincidio_canonico,
        "coincidio_esqueleto_etapa3": coincidio_esqueleto,
        "bloque_id_etapa2": bloque_id,
        "esqueleto_id_etapa3": esqueleto_id,
        "huella_canonica": norm.huella_canonica,
        "huella_esqueleto": ext.huella_esqueleto,
        "evaluacion": eval_dict,
    }

    with _LOCK_DB_ETAPA_4:
        conn = _abrir_conexion_sqlite_etapa4()
        try:
            _crear_esquema_sqlite_etapa4(conn)
            cur = conn.execute(
                """
                INSERT INTO decisiones_racm (
                    ruta_elegida,
                    motivo,
                    prioridad,
                    confianza,
                    origen,
                    etiqueta,
                    huella_canonica,
                    huella_esqueleto,
                    longitud_chars,
                    puntaje_complejidad,
                    ahorro_esfuerzo_pct,
                    payload_json,
                    registrado_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    ruta_elegida,
                    motivo,
                    prioridad,
                    confianza,
                    origen_limpio,
                    etiqueta_limpia,
                    norm.huella_canonica,
                    ext.huella_esqueleto,
                    evaluacion.longitud_chars,
                    evaluacion.puntaje_complejidad,
                    evaluacion.ahorro_esfuerzo_porcentaje,
                    json.dumps(payload_resumen, ensure_ascii=False),
                    ahora_utc,
                ),
            )
            decision_id = int(cur.lastrowid)
            conn.commit()
        finally:
            conn.close()

    escribir_evento_log(
        mensaje=(
            f"RACM Etapa 4 ruta='{ruta_elegida}' decision_id={decision_id} "
            f"ahorro={evaluacion.ahorro_esfuerzo_porcentaje}% puntaje={evaluacion.puntaje_complejidad}"
        ),
        nivel="INFO",
        categoria="RACM_DECISION",
        metadatos={
            "decision_id": decision_id,
            "ruta_elegida": ruta_elegida,
            "ahorro_pct": evaluacion.ahorro_esfuerzo_porcentaje,
        },
    )

    return DecisionEnrutamientoRACM(
        ruta_elegida=ruta_elegida,
        motivo=motivo,
        prioridad=prioridad,
        confianza=confianza,
        coincidio_canonico_etapa2=coincidio_canonico,
        coincidio_esqueleto_etapa3=coincidio_esqueleto,
        bloque_id_etapa2=bloque_id,
        esqueleto_id_etapa3=esqueleto_id,
        huella_canonica=norm.huella_canonica,
        huella_esqueleto=ext.huella_esqueleto,
        evaluacion=eval_dict,
        persistido_en=str(DB_FILE_ETAPA_4),
        decision_id=decision_id,
        registrado_utc=ahora_utc,
    )


def listar_decisiones_racm_etapa_4(
    limite: int = DEFAULT_DECISIONES_CONSULTA,
    ruta_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Lista decisiones RACM registradas y calcula promedios de ahorro."""
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_DECISIONES_CONSULTA,
        minimo=1,
        maximo=MAX_DECISIONES_CONSULTA,
    )
    ruta_limpia = str(ruta_filtro).strip().upper() if ruta_filtro else ""

    with _LOCK_DB_ETAPA_4:
        conn = _abrir_conexion_sqlite_etapa4()
        try:
            _crear_esquema_sqlite_etapa4(conn)
            if ruta_limpia:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM decisiones_racm
                    WHERE ruta_elegida = ?
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (ruta_limpia, limite_seguro),
                ).fetchall()
                agg = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total,
                        COALESCE(AVG(ahorro_esfuerzo_pct), 0.0) AS promedio_ahorro_pct,
                        COALESCE(AVG(puntaje_complejidad), 0.0) AS promedio_complejidad
                    FROM decisiones_racm
                    WHERE ruta_elegida = ?;
                    """,
                    (ruta_limpia,),
                ).fetchone()
            else:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM decisiones_racm
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (limite_seguro,),
                ).fetchall()
                agg = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total,
                        COALESCE(AVG(ahorro_esfuerzo_pct), 0.0) AS promedio_ahorro_pct,
                        COALESCE(AVG(puntaje_complejidad), 0.0) AS promedio_complejidad
                    FROM decisiones_racm;
                    """,
                ).fetchone()
        finally:
            conn.close()

    registros = [
        asdict(
            RegistroDecisionSQLite(
                id=int(f["id"]),
                ruta_elegida=str(f["ruta_elegida"]),
                motivo=str(f["motivo"]),
                prioridad=int(f["prioridad"]),
                confianza=float(f["confianza"]),
                origen=str(f["origen"]),
                etiqueta=str(f["etiqueta"]),
                huella_canonica=str(f["huella_canonica"]),
                huella_esqueleto=str(f["huella_esqueleto"]),
                longitud_chars=int(f["longitud_chars"]),
                puntaje_complejidad=float(f["puntaje_complejidad"]),
                ahorro_esfuerzo_pct=float(f["ahorro_esfuerzo_pct"]),
                registrado_utc=str(f["registrado_utc"]),
            )
        )
        for f in filas
    ]

    distribucion = dict(Counter(r["ruta_elegida"] for r in registros))
    return {
        "etapa": ETAPA_CUARTA,
        "archivo_db": str(DB_FILE_ETAPA_4),
        "filtro_ruta": ruta_limpia or None,
        "limite_solicitado": limite_seguro,
        "total_decisiones_en_base": int(agg["total"]),
        "promedio_ahorro_esfuerzo_pct": round(float(agg["promedio_ahorro_pct"]), 2),
        "promedio_puntaje_complejidad": round(float(agg["promedio_complejidad"]), 2),
        "distribucion_en_muestra": distribucion,
        "decisiones_devueltas": len(registros),
        "decisiones": registros,
    }


ESTADO_ETAPA_4: Dict[str, Any] = inicializar_base_etapa_4()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 4
# ==============================================================================

@app.route("/etapa-4", methods=["GET"])
def ruta_etapa_4():
    """Devuelve estado y metricas generales del motor de enrutamiento RACM."""
    info = inicializar_base_etapa_4()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_CUARTA,
            "racm": info,
            "rutas_disponibles_racm": [
                RUTA_CERO_RECOMPUTO,
                RUTA_ENSAMBLAJE_FRACTAL,
                RUTA_ABSTRACCION_NUEVA,
                RUTA_CHUNK_LIGERO,
            ],
            "rutas_etapa_4": [
                "/etapa-4",
                "/etapa-4/enrutar",
                "/etapa-4/decisiones",
                "/etapa-4/simular-lote",
            ],
        }
    )


@app.route("/etapa-4/enrutar", methods=["POST", "GET"])
def ruta_enrutar_etapa_4():
    """Evalua una entrada y selecciona la ruta optima bajo el criterio RACM."""
    texto = ""
    origen = "api"
    etiqueta = "enrutamiento_etapa4"
    persistir_previas = True

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            texto = datos.get("texto", "")
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "enrutamiento_etapa4"))
            if "persistir_previas" in datos:
                persistir_previas = bool(datos.get("persistir_previas"))
        elif request.form and "texto" in request.form:
            texto = request.form.get("texto", "")
            origen = str(request.form.get("origen", "form"))
        elif request.data:
            texto = request.data.decode("utf-8", errors="replace")
    else:
        texto = request.args.get("texto", "")
        origen = str(request.args.get("origen", "query"))
        persistir_previas = str(request.args.get("persistir_previas", "1")).strip().lower() not in (
            "0",
            "false",
            "no",
        )

    if not str(texto or "").strip():
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_CUARTA,
                "mensaje": "Debes enviar un campo 'texto' no vacio para enrutar.",
            },
            codigo_http=400,
        )

    decision = enrutar_entrada_racm(
        texto_crudo=texto,
        origen=origen,
        etiqueta=etiqueta,
        persistir_en_etapas_previas=persistir_previas,
    )
    escribir_auditoria(
        accion="ENRUTAMIENTO_RACM_ETAPA4",
        detalle=(
            f"Decision_id={decision.decision_id}, ruta={decision.ruta_elegida}, "
            f"ahorro={decision.evaluacion.get('ahorro_esfuerzo_porcentaje')}%"
        ),
        metadatos={
            "decision_id": decision.decision_id,
            "ruta_elegida": decision.ruta_elegida,
        },
    )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_CUARTA,
            "decision": asdict(decision),
        }
    )


@app.route("/etapa-4/decisiones", methods=["GET"])
def ruta_decisiones_etapa_4():
    """Consulta el historial de decisiones RACM y sus promedios de ahorro."""
    limite = request.args.get("limite", str(DEFAULT_DECISIONES_CONSULTA))
    ruta = request.args.get("ruta")
    listado = listar_decisiones_racm_etapa_4(limite=limite, ruta_filtro=ruta)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_CUARTA,
            "consulta": listado,
        }
    )


@app.route("/etapa-4/simular-lote", methods=["POST"])
def ruta_simular_lote_etapa_4():
    """Enruta una lista de textos en lote y resume el ahorro agregado."""
    datos = request.get_json(silent=True)
    if not isinstance(datos, dict) or not isinstance(datos.get("textos"), list):
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_CUARTA,
                "mensaje": "Debes enviar un JSON con la clave 'textos' como lista.",
            },
            codigo_http=400,
        )

    textos_raw = datos.get("textos", [])[:MAX_LOTE_ENTRADAS]
    origen = str(datos.get("origen", "lote_racm"))
    etiqueta = str(datos.get("etiqueta", "simulacion_lote_etapa4"))

    resultados: List[Dict[str, Any]] = []
    ahorros: List[float] = []
    costos_brutos: List[float] = []
    costos_enrutados: List[float] = []

    for item in textos_raw:
        if not str(item or "").strip():
            continue
        dec = enrutar_entrada_racm(
            texto_crudo=item,
            origen=origen,
            etiqueta=etiqueta,
            persistir_en_etapas_previas=True,
        )
        resultados.append(asdict(dec))
        ahorros.append(float(dec.evaluacion.get("ahorro_esfuerzo_porcentaje", 0.0)))
        costos_brutos.append(float(dec.evaluacion.get("costo_bruto_estimado", 0.0)))
        costos_enrutados.append(float(dec.evaluacion.get("costo_enrutado_estimado", 0.0)))

    total_bruto = round(sum(costos_brutos), 3)
    total_enrutado = round(sum(costos_enrutados), 3)
    ahorro_global_pct = (
        round(max(0.0, ((total_bruto - total_enrutado) / total_bruto) * 100.0), 2)
        if total_bruto > 0
        else 0.0
    )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_CUARTA,
            "total_procesados": len(resultados),
            "costo_bruto_total": total_bruto,
            "costo_enrutado_total": total_enrutado,
            "ahorro_global_estimado_pct": ahorro_global_pct,
            "promedio_ahorro_item_pct": round(sum(ahorros) / len(ahorros), 2) if ahorros else 0.0,
            "resultados": resultados,
        }
    )
from collections import deque

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 5: SEGMENTACION EN CHUNKS Y PROTECCION DE MEMORIA
# ==============================================================================
# Modulo de la Etapa 5 del motor C-Pro-Fractal.
# Disenado para insertarse ARRIBA del bloque `if __name__ == "__main__":`
# de `app.py` (sin repetir `if __name__`).
#
# Responsabilidades de esta etapa:
#   1. Fragmentar textos, reportes o flujos extensos en trozos (chunks)
#      controlados respetando limites de caracteres y fronteras naturales
#      (saltos de linea o espacios) para no saturar instancias ligeras.
#   2. Analizar cada chunk con huella propia, posicion, tamano y esqueleto
#      ligero sin cargar todo en bloque desordenado.
#   3. Persistir lotes de chunking y sus fragmentos en SQLite
#      (`lotes_chunk_etapa5` y `fragmentos_chunk_etapa5`) con control de
#      presupuesto de memoria y soporte de streaming/iteracion segura.
#   4. Reconstruir o reensamblar un texto a partir de sus fragmentos
#      verificando integridad por huella SHA-256.
#   5. Exponer rutas HTTP `/etapa-5`, `/etapa-5/fragmentar`,
#      `/etapa-5/reensamblar` y `/etapa-5/lotes` integradas con el log,
#      auditoria y etapas previas.
# ==============================================================================

ETAPA_QUINTA: int = 5
DB_FILE_ETAPA_5: Path = DATA_DIR / "c_pro_fractal_etapa5.sqlite3"

TAMANO_CHUNK_POR_DEFECTO: int = 1_200
TAMANO_CHUNK_MINIMO: int = 100
TAMANO_CHUNK_MAXIMO: int = 25_000
SOLAPAMIENTO_POR_DEFECTO: int = 0
SOLAPAMIENTO_MAXIMO: int = 2_000
MAX_FRAGMENTOS_POR_LOTE: int = 1_000
MAX_LOTES_CONSULTA: int = 200
DEFAULT_LOTES_CONSULTA: int = 25
PRESUPUESTO_MEMORIA_LOTE_CHARS: int = 500_000

_LOCK_DB_ETAPA_5 = threading.RLock()
_VENTANA_CHUNKS_RECIENTES: deque = deque(maxlen=80)


@dataclass
class FragmentoChunk:
    indice: int
    total_fragmentos: int
    inicio_char: int
    fin_char: int
    longitud_chars: int
    solapamiento_previo_chars: int
    huella_fragmento: str
    huella_esqueleto_fragmento: str
    esqueleto_fragmento: str
    contenido: str


@dataclass
class ResultadoSegmentacionChunks:
    lote_id: int
    huella_documento: str
    longitud_total_chars: int
    tamano_chunk: int
    solapamiento_chars: int
    total_fragmentos: int
    presupuesto_memoria_ok: bool
    fragmentos_truncados_por_limite: bool
    persistido_en: str
    fragmentos: List[Dict[str, Any]]
    creado_utc: str


@dataclass
class ResultadoReensamblajeChunks:
    lote_id: int
    fragmentos_usados: int
    fragmentos_faltantes: List[int]
    longitud_reconstruida: int
    huella_reconstruida: str
    coincide_con_documento_original: bool
    texto_reensamblado: str
    reensamblado_utc: str


@dataclass
class RegistroLoteChunkSQLite:
    id: int
    huella_documento: str
    origen: str
    etiqueta: str
    longitud_total_chars: int
    tamano_chunk: int
    solapamiento_chars: int
    total_fragmentos: int
    presupuesto_memoria_ok: int
    creado_utc: str


# ==============================================================================
# MOTOR DE SEGMENTACION SEGURA Y REENSAMBLAJE DE FRAGMENTOS
# ==============================================================================

def _buscar_corte_limpio(
    texto: str,
    inicio: int,
    fin_ideal: int,
    ventana_retroceso: int = 120,
) -> int:
    """Busca un salto de linea o espacio cercano a `fin_ideal` para evitar cortes bruscos."""
    longitud = len(texto)
    if fin_ideal >= longitud:
        return longitud
    if fin_ideal <= inicio:
        return min(longitud, inicio + 1)

    limite_inferior = max(inicio + 1, fin_ideal - ventana_retroceso)
    segmento_ventana = texto[limite_inferior:fin_ideal]

    idx_salto = segmento_ventana.rfind("\n")
    if idx_salto != -1:
        candidato = limite_inferior + idx_salto + 1
        if candidato > inicio:
            return candidato

    idx_espacio = segmento_ventana.rfind(" ")
    if idx_espacio != -1:
        candidato = limite_inferior + idx_espacio + 1
        if candidato > inicio:
            return candidato

    return fin_ideal


def iterar_fragmentos_texto(
    texto_crudo: Any,
    tamano_chunk: int = TAMANO_CHUNK_POR_DEFECTO,
    solapamiento: int = SOLAPAMIENTO_POR_DEFECTO,
    incluir_esqueleto: bool = True,
):
    """Generador (streaming) de fragmentos `FragmentoChunk` de bajo consumo."""
    texto_limpio = limpiar_texto_base(texto_crudo)
    if not texto_limpio:
        return

    tam_seguro = parsear_entero_seguro(
        tamano_chunk,
        defecto=TAMANO_CHUNK_POR_DEFECTO,
        minimo=TAMANO_CHUNK_MINIMO,
        maximo=TAMANO_CHUNK_MAXIMO,
    )
    solap_seguro = parsear_entero_seguro(
        solapamiento,
        defecto=SOLAPAMIENTO_POR_DEFECTO,
        minimo=0,
        maximo=min(SOLAPAMIENTO_MAXIMO, tam_seguro // 2),
    )

    longitud_total = len(texto_limpio)
    cortes: List[Tuple[int, int, int]] = []
    cursor = 0
    solap_aplicado = 0

    while cursor < longitud_total and len(cortes) < MAX_FRAGMENTOS_POR_LOTE:
        fin_ideal = min(longitud_total, cursor + tam_seguro)
        fin_real = _buscar_corte_limpio(texto_limpio, cursor, fin_ideal)
        if fin_real <= cursor:
            fin_real = min(longitud_total, cursor + tam_seguro)

        cortes.append((cursor, fin_real, solap_aplicado))
        if fin_real >= longitud_total:
            break

        siguiente_inicio = max(cursor + 1, fin_real - solap_seguro)
        solap_aplicado = max(0, fin_real - siguiente_inicio)
        cursor = siguiente_inicio

    total_frag = len(cortes)
    for indice, (ini, fin, solap_prev) in enumerate(cortes, start=1):
        trozo = texto_limpio[ini:fin]
        huella_frag = calcular_sha256_texto(trozo)
        if incluir_esqueleto:
            ext = extraer_esqueleto_y_variables(trozo)
            huella_esq = ext.huella_esqueleto
            esq_txt = ext.esqueleto_texto
        else:
            huella_esq = ""
            esq_txt = ""

        yield FragmentoChunk(
            indice=indice,
            total_fragmentos=total_frag,
            inicio_char=ini,
            fin_char=fin,
            longitud_chars=len(trozo),
            solapamiento_previo_chars=solap_prev,
            huella_fragmento=huella_frag,
            huella_esqueleto_fragmento=huella_esq,
            esqueleto_fragmento=esq_txt,
            contenido=trozo,
        )


def segmentar_texto_en_chunks(
    texto_crudo: Any,
    tamano_chunk: int = TAMANO_CHUNK_POR_DEFECTO,
    solapamiento: int = SOLAPAMIENTO_POR_DEFECTO,
    incluir_esqueleto: bool = True,
) -> Dict[str, Any]:
    """Ejecuta la segmentacion completa de un texto en memoria controlada."""
    texto_limpio = limpiar_texto_base(texto_crudo)
    huella_doc = calcular_sha256_texto(texto_limpio)
    long_total = len(texto_limpio)

    tam_seguro = parsear_entero_seguro(
        tamano_chunk,
        defecto=TAMANO_CHUNK_POR_DEFECTO,
        minimo=TAMANO_CHUNK_MINIMO,
        maximo=TAMANO_CHUNK_MAXIMO,
    )
    solap_seguro = parsear_entero_seguro(
        solapamiento,
        defecto=SOLAPAMIENTO_POR_DEFECTO,
        minimo=0,
        maximo=min(SOLAPAMIENTO_MAXIMO, tam_seguro // 2),
    )

    fragmentos_lista: List[Dict[str, Any]] = []
    acumulado_chars = 0
    presupuesto_ok = True
    truncado_por_limite = False

    for frag in iterar_fragmentos_texto(
        texto_crudo=texto_limpio,
        tamano_chunk=tam_seguro,
        solapamiento=solap_seguro,
        incluir_esqueleto=incluir_esqueleto,
    ):
        if acumulado_chars + frag.longitud_chars > PRESUPUESTO_MEMORIA_LOTE_CHARS:
            presupuesto_ok = False
            truncado_por_limite = True
            break
        acumulado_chars += frag.longitud_chars
        fragmentos_lista.append(asdict(frag))

    if len(fragmentos_lista) >= MAX_FRAGMENTOS_POR_LOTE and long_total > 0:
        truncado_por_limite = True

    return {
        "huella_documento": huella_doc,
        "longitud_total_chars": long_total,
        "tamano_chunk": tam_seguro,
        "solapamiento_chars": solap_seguro,
        "total_fragmentos": len(fragmentos_lista),
        "presupuesto_memoria_ok": presupuesto_ok,
        "fragmentos_truncados_por_limite": truncado_por_limite,
        "fragmentos": fragmentos_lista,
    }


# ==============================================================================
# PERSISTENCIA Y CONSULTA DE LOTES DE CHUNKS EN SQLITE (ETAPA 5)
# ==============================================================================

def _abrir_conexion_sqlite_etapa5() -> sqlite3.Connection:
    """Abre una conexion SQLite dedicada a lotes y fragmentos en modo WAL."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_5),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa5(conn: sqlite3.Connection) -> None:
    """Crea tablas e indices de lotes y fragmentos para la Etapa 5."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS lotes_chunk_etapa5 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            huella_documento TEXT NOT NULL,
            origen TEXT NOT NULL DEFAULT 'general',
            etiqueta TEXT NOT NULL DEFAULT 'chunk_etapa5',
            longitud_total_chars INTEGER NOT NULL DEFAULT 0,
            tamano_chunk INTEGER NOT NULL DEFAULT 1200,
            solapamiento_chars INTEGER NOT NULL DEFAULT 0,
            total_fragmentos INTEGER NOT NULL DEFAULT 0,
            presupuesto_memoria_ok INTEGER NOT NULL DEFAULT 1,
            creado_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS fragmentos_chunk_etapa5 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            lote_id INTEGER NOT NULL,
            indice INTEGER NOT NULL,
            total_fragmentos INTEGER NOT NULL,
            inicio_char INTEGER NOT NULL,
            fin_char INTEGER NOT NULL,
            longitud_chars INTEGER NOT NULL,
            solapamiento_previo_chars INTEGER NOT NULL DEFAULT 0,
            huella_fragmento TEXT NOT NULL,
            huella_esqueleto_fragmento TEXT NOT NULL DEFAULT '',
            esqueleto_fragmento TEXT NOT NULL DEFAULT '',
            contenido TEXT NOT NULL,
            FOREIGN KEY (lote_id) REFERENCES lotes_chunk_etapa5(id)
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_lotes_huella_doc
        ON lotes_chunk_etapa5 (huella_documento, id DESC);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_fragmentos_lote_indice
        ON fragmentos_chunk_etapa5 (lote_id, indice ASC);
        """
    )
    conn.commit()


def inicializar_base_etapa_5() -> Dict[str, Any]:
    """Inicializa la base SQLite de la Etapa 5 y devuelve su diagnostico."""
    with _LOCK_DB_ETAPA_5:
        conn = _abrir_conexion_sqlite_etapa5()
        try:
            _crear_esquema_sqlite_etapa5(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_lotes = conn.execute(
                "SELECT COUNT(*) FROM lotes_chunk_etapa5;"
            ).fetchone()[0]
            total_fragmentos = conn.execute(
                "SELECT COUNT(*) FROM fragmentos_chunk_etapa5;"
            ).fetchone()[0]
        finally:
            conn.close()

    info = {
        "etapa": ETAPA_QUINTA,
        "archivo_db": str(DB_FILE_ETAPA_5),
        "existe_db": DB_FILE_ETAPA_5.exists(),
        "tamano_bytes": DB_FILE_ETAPA_5.stat().st_size if DB_FILE_ETAPA_5.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "total_lotes_registrados": int(total_lotes),
        "total_fragmentos_guardados": int(total_fragmentos),
        "presupuesto_memoria_lote_chars": PRESUPUESTO_MEMORIA_LOTE_CHARS,
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_QUINTA} chunks-SQLite lista en {DB_FILE_ETAPA_5.name} "
            f"(lotes={info['total_lotes_registrados']}, fragmentos={info['total_fragmentos_guardados']})."
        ),
        nivel="INFO",
        categoria="CHUNKS_ETAPA5",
        metadatos=info,
    )
    return info


def guardar_lote_chunks_etapa_5(
    texto_crudo: Any,
    tamano_chunk: int = TAMANO_CHUNK_POR_DEFECTO,
    solapamiento: int = SOLAPAMIENTO_POR_DEFECTO,
    origen: str = "general",
    etiqueta: str = "chunk_etapa5",
    incluir_esqueleto: bool = True,
) -> ResultadoSegmentacionChunks:
    """Segmenta un texto en chunks y persiste el lote y fragmentos en SQLite."""
    seg = segmentar_texto_en_chunks(
        texto_crudo=texto_crudo,
        tamano_chunk=tamano_chunk,
        solapamiento=solapamiento,
        incluir_esqueleto=incluir_esqueleto,
    )
    origen_limpio = (str(origen or "general").strip() or "general")[:64]
    etiqueta_limpia = (str(etiqueta or "chunk_etapa5").strip() or "chunk_etapa5")[:64]
    ahora_utc = obtener_timestamp_utc()

    with _LOCK_DB_ETAPA_5:
        conn = _abrir_conexion_sqlite_etapa5()
        try:
            _crear_esquema_sqlite_etapa5(conn)
            cur = conn.execute(
                """
                INSERT INTO lotes_chunk_etapa5 (
                    huella_documento,
                    origen,
                    etiqueta,
                    longitud_total_chars,
                    tamano_chunk,
                    solapamiento_chars,
                    total_fragmentos,
                    presupuesto_memoria_ok,
                    creado_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    seg["huella_documento"],
                    origen_limpio,
                    etiqueta_limpia,
                    seg["longitud_total_chars"],
                    seg["tamano_chunk"],
                    seg["solapamiento_chars"],
                    seg["total_fragmentos"],
                    1 if seg["presupuesto_memoria_ok"] else 0,
                    ahora_utc,
                ),
            )
            lote_id = int(cur.lastrowid)

            for frag in seg["fragmentos"]:
                conn.execute(
                    """
                    INSERT INTO fragmentos_chunk_etapa5 (
                        lote_id,
                        indice,
                        total_fragmentos,
                        inicio_char,
                        fin_char,
                        longitud_chars,
                        solapamiento_previo_chars,
                        huella_fragmento,
                        huella_esqueleto_fragmento,
                        esqueleto_fragmento,
                        contenido
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        lote_id,
                        int(frag["indice"]),
                        int(frag["total_fragmentos"]),
                        int(frag["inicio_char"]),
                        int(frag["fin_char"]),
                        int(frag["longitud_chars"]),
                        int(frag["solapamiento_previo_chars"]),
                        str(frag["huella_fragmento"]),
                        str(frag["huella_esqueleto_fragmento"]),
                        str(frag["esqueleto_fragmento"]),
                        str(frag["contenido"]),
                    ),
                )
            conn.commit()
        finally:
            conn.close()

    _VENTANA_CHUNKS_RECIENTES.append(
        {
            "lote_id": lote_id,
            "huella_documento": seg["huella_documento"][:16],
            "total_fragmentos": seg["total_fragmentos"],
            "longitud_total_chars": seg["longitud_total_chars"],
            "creado_utc": ahora_utc,
        }
    )

    escribir_evento_log(
        mensaje=(
            f"Etapa 5 lote_id={lote_id} creado con {seg['total_fragmentos']} fragmentos "
            f"({seg['longitud_total_chars']} chars)."
        ),
        nivel="INFO",
        categoria="CHUNKS_LOTE",
        metadatos={
            "lote_id": lote_id,
            "total_fragmentos": seg["total_fragmentos"],
            "origen": origen_limpio,
        },
    )

    return ResultadoSegmentacionChunks(
        lote_id=lote_id,
        huella_documento=seg["huella_documento"],
        longitud_total_chars=seg["longitud_total_chars"],
        tamano_chunk=seg["tamano_chunk"],
        solapamiento_chars=seg["solapamiento_chars"],
        total_fragmentos=seg["total_fragmentos"],
        presupuesto_memoria_ok=seg["presupuesto_memoria_ok"],
        fragmentos_truncados_por_limite=seg["fragmentos_truncados_por_limite"],
        persistido_en=str(DB_FILE_ETAPA_5),
        fragmentos=seg["fragmentos"],
        creado_utc=ahora_utc,
    )


def listar_lotes_chunks_etapa_5(
    limite: int = DEFAULT_LOTES_CONSULTA,
    origen_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Lista lotes de chunking almacenados en SQLite."""
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_LOTES_CONSULTA,
        minimo=1,
        maximo=MAX_LOTES_CONSULTA,
    )
    origen_limpio = str(origen_filtro).strip() if origen_filtro else ""

    with _LOCK_DB_ETAPA_5:
        conn = _abrir_conexion_sqlite_etapa5()
        try:
            _crear_esquema_sqlite_etapa5(conn)
            if origen_limpio:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM lotes_chunk_etapa5
                    WHERE origen = ?
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (origen_limpio, limite_seguro),
                ).fetchall()
            else:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM lotes_chunk_etapa5
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (limite_seguro,),
                ).fetchall()
        finally:
            conn.close()

    lotes = [
        asdict(
            RegistroLoteChunkSQLite(
                id=int(f["id"]),
                huella_documento=str(f["huella_documento"]),
                origen=str(f["origen"]),
                etiqueta=str(f["etiqueta"]),
                longitud_total_chars=int(f["longitud_total_chars"]),
                tamano_chunk=int(f["tamano_chunk"]),
                solapamiento_chars=int(f["solapamiento_chars"]),
                total_fragmentos=int(f["total_fragmentos"]),
                presupuesto_memoria_ok=int(f["presupuesto_memoria_ok"]),
                creado_utc=str(f["creado_utc"]),
            )
        )
        for f in filas
    ]

    return {
        "etapa": ETAPA_QUINTA,
        "archivo_db": str(DB_FILE_ETAPA_5),
        "filtro_origen": origen_limpio or None,
        "limite_solicitado": limite_seguro,
        "lotes_devueltos": len(lotes),
        "lotes": lotes,
    }


def reensamblar_lote_etapa_5(lote_id: int) -> Optional[ResultadoReensamblajeChunks]:
    """Reconstruye el texto de un lote desde sus fragmentos y valida su huella."""
    if lote_id < 1:
        return None

    with _LOCK_DB_ETAPA_5:
        conn = _abrir_conexion_sqlite_etapa5()
        try:
            _crear_esquema_sqlite_etapa5(conn)
            lote = conn.execute(
                "SELECT * FROM lotes_chunk_etapa5 WHERE id = ? LIMIT 1;",
                (int(lote_id),),
            ).fetchone()
            if lote is None:
                return None

            filas_frag = conn.execute(
                """
                SELECT indice, total_fragmentos, solapamiento_previo_chars, contenido
                FROM fragmentos_chunk_etapa5
                WHERE lote_id = ?
                ORDER BY indice ASC;
                """,
                (int(lote_id),),
            ).fetchall()
        finally:
            conn.close()

    esperados = int(lote["total_fragmentos"])
    indices_presentes = [int(f["indice"]) for f in filas_frag]
    conjunto_presente = set(indices_presentes)
    faltantes = [i for i in range(1, esperados + 1) if i not in conjunto_presente]

    partes: List[str] = []
    for idx_pos, fila in enumerate(filas_frag):
        contenido_frag = str(fila["contenido"])
        solap_prev = int(fila["solapamiento_previo_chars"])
        if idx_pos > 0 and solap_prev > 0 and solap_prev < len(contenido_frag):
            partes.append(contenido_frag[solap_prev:])
        else:
            partes.append(contenido_frag)

    texto_reconstruido = "".join(partes)
    huella_rec = calcular_sha256_texto(texto_reconstruido)
    coincide = (
        len(faltantes) == 0
        and int(lote["solapamiento_chars"]) == 0
        and huella_rec == str(lote["huella_documento"])
    )

    return ResultadoReensamblajeChunks(
        lote_id=int(lote_id),
        fragmentos_usados=len(filas_frag),
        fragmentos_faltantes=faltantes,
        longitud_reconstruida=len(texto_reconstruido),
        huella_reconstruida=huella_rec,
        coincide_con_documento_original=coincide,
        texto_reensamblado=texto_reconstruido,
        reensamblado_utc=obtener_timestamp_utc(),
    )


ESTADO_ETAPA_5: Dict[str, Any] = inicializar_base_etapa_5()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 5
# ==============================================================================

@app.route("/etapa-5", methods=["GET"])
def ruta_etapa_5():
    """Devuelve estado y configuracion del motor de chunking de la Etapa 5."""
    info = inicializar_base_etapa_5()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_QUINTA,
            "chunking": info,
            "parametros_seguridad": {
                "tamano_chunk_defecto": TAMANO_CHUNK_POR_DEFECTO,
                "tamano_chunk_minimo": TAMANO_CHUNK_MINIMO,
                "tamano_chunk_maximo": TAMANO_CHUNK_MAXIMO,
                "solapamiento_maximo": SOLAPAMIENTO_MAXIMO,
                "max_fragmentos_por_lote": MAX_FRAGMENTOS_POR_LOTE,
                "presupuesto_memoria_lote_chars": PRESUPUESTO_MEMORIA_LOTE_CHARS,
            },
            "ventana_reciente": list(_VENTANA_CHUNKS_RECIENTES)[-15:],
            "rutas_etapa_5": [
                "/etapa-5",
                "/etapa-5/fragmentar",
                "/etapa-5/reensamblar",
                "/etapa-5/lotes",
            ],
        }
    )


@app.route("/etapa-5/fragmentar", methods=["POST", "GET"])
def ruta_fragmentar_etapa_5():
    """Segmenta un texto en chunks y opcionalmente guarda el lote en SQLite."""
    texto = ""
    tamano = TAMANO_CHUNK_POR_DEFECTO
    solap = SOLAPAMIENTO_POR_DEFECTO
    origen = "api"
    etiqueta = "chunk_etapa5"
    incluir_esq = True
    persistir = True

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            texto = datos.get("texto", "")
            tamano = parsear_entero_seguro(datos.get("tamano_chunk"), TAMANO_CHUNK_POR_DEFECTO)
            solap = parsear_entero_seguro(datos.get("solapamiento"), SOLAPAMIENTO_POR_DEFECTO)
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "chunk_etapa5"))
            if "incluir_esqueleto" in datos:
                incluir_esq = bool(datos.get("incluir_esqueleto"))
            if "persistir" in datos:
                persistir = bool(datos.get("persistir"))
        elif request.form and "texto" in request.form:
            texto = request.form.get("texto", "")
            tamano = parsear_entero_seguro(request.form.get("tamano_chunk"), TAMANO_CHUNK_POR_DEFECTO)
            solap = parsear_entero_seguro(request.form.get("solapamiento"), SOLAPAMIENTO_POR_DEFECTO)
        elif request.data:
            texto = request.data.decode("utf-8", errors="replace")
    else:
        texto = request.args.get("texto", "")
        tamano = parsear_entero_seguro(request.args.get("tamano_chunk"), TAMANO_CHUNK_POR_DEFECTO)
        solap = parsear_entero_seguro(request.args.get("solapamiento"), SOLAPAMIENTO_POR_DEFECTO)
        origen = str(request.args.get("origen", "query"))
        persistir = str(request.args.get("persistir", "1")).strip().lower() not in (
            "0",
            "false",
            "no",
        )

    if not str(texto or "").strip():
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_QUINTA,
                "mensaje": "Debes enviar un campo 'texto' no vacio para fragmentar.",
            },
            codigo_http=400,
        )

    if persistir:
        resultado_lote = guardar_lote_chunks_etapa_5(
            texto_crudo=texto,
            tamano_chunk=tamano,
            solapamiento=solap,
            origen=origen,
            etiqueta=etiqueta,
            incluir_esqueleto=incluir_esq,
        )
        escribir_auditoria(
            accion="FRAGMENTACION_CHUNKS_ETAPA5",
            detalle=(
                f"Lote_id={resultado_lote.lote_id}, fragmentos={resultado_lote.total_fragmentos}, "
                f"chars={resultado_lote.longitud_total_chars}"
            ),
            metadatos={
                "lote_id": resultado_lote.lote_id,
                "total_fragmentos": resultado_lote.total_fragmentos,
            },
        )
        return _responder_json(
            {
                "estado": "ok",
                "etapa": ETAPA_QUINTA,
                "persistido": True,
                "segmentacion": asdict(resultado_lote),
            }
        )

    seg_sin_guardar = segmentar_texto_en_chunks(
        texto_crudo=texto,
        tamano_chunk=tamano,
        solapamiento=solap,
        incluir_esqueleto=incluir_esq,
    )
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_QUINTA,
            "persistido": False,
            "segmentacion": seg_sin_guardar,
        }
    )


@app.route("/etapa-5/reensamblar", methods=["POST", "GET"])
def ruta_reensamblar_etapa_5():
    """Reconstruye un lote guardado en SQLite a partir de su `lote_id`."""
    lote_raw = None
    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            lote_raw = datos.get("lote_id")
    else:
        lote_raw = request.args.get("lote_id")

    lote_id = parsear_entero_seguro(lote_raw, defecto=-1, minimo=1)
    if lote_id == -1:
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_QUINTA,
                "mensaje": "Debes indicar un 'lote_id' entero positivo.",
            },
            codigo_http=400,
        )

    reensamblado = reensamblar_lote_etapa_5(lote_id)
    if reensamblado is None:
        return _responder_json(
            {
                "estado": "error",
                "codigo": 404,
                "etapa": ETAPA_QUINTA,
                "mensaje": f"No se encontro el lote de chunks con id {lote_id}.",
            },
            codigo_http=404,
        )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_QUINTA,
            "reensamblaje": asdict(reensamblado),
        }
    )


@app.route("/etapa-5/lotes", methods=["GET"])
def ruta_lotes_etapa_5():
    """Lista los lotes de fragmentos registrados en la Etapa 5."""
    limite = request.args.get("limite", str(DEFAULT_LOTES_CONSULTA))
    origen = request.args.get("origen")
    listado = listar_lotes_chunks_etapa_5(limite=limite, origen_filtro=origen)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_QUINTA,
            "consulta": listado,
        }
    )
from collections import deque

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 6: CACHE FRACTAL DE RESULTADOS Y MEMORIA CALIENTE
# ==============================================================================
# Modulo de la Etapa 6 del motor C-Pro-Fractal.
# Disenado para insertarse ARRIBA del bloque `if __name__ == "__main__":`
# de `app.py` (sin repetir `if __name__`).
#
# Responsabilidades de esta etapa:
#   1. Mantener una cache en memoria (LRU/TTL ligero) para respuestas o
#      resultados de esqueletos/bloques calientes sin golpear SQLite cada vez,
#      cuidando el limite de entradas y bytes en instancias ligeras.
#   2. Persistir entradas de cache promocionadas en SQLite (`cache_fractal_etapa6`)
#      con contador de aciertos (hits), fallos (misses), TTL y huella de
#      verificacion para supervivencia ante reinicios.
#   3. Soportar promocion automatica desde bloques (Etapa 2) o esqueletos
#      (Etapa 3), invalidacion puntual o por prefijo/origen, y depuracion de
#      entradas expiradas.
#   4. Calcular tasa de acierto (hit rate), ahorro estimado de latencia/computo
#      y estado de memoria en tiempo real.
#   5. Exponer rutas HTTP `/etapa-6`, `/etapa-6/guardar`, `/etapa-6/consultar`,
#      `/etapa-6/invalidar` y `/etapa-6/promover` integradas con el log y
#      auditoria base.
# ==============================================================================

ETAPA_SEXTA: int = 6
DB_FILE_ETAPA_6: Path = DATA_DIR / "c_pro_fractal_etapa6.sqlite3"

MAX_ENTRADAS_CACHE_MEMORIA: int = 256
MAX_BYTES_CACHE_MEMORIA: int = 2 * 1024 * 1024
TTL_CACHE_SEGUNDOS_POR_DEFECTO: int = 3600
TTL_CACHE_MINIMO: int = 10
TTL_CACHE_MAXIMO: int = 86_400 * 7
MAX_CACHE_CONSULTA: int = 200
DEFAULT_CACHE_CONSULTA: int = 25

_LOCK_CACHE_ETAPA_6 = threading.RLock()
_LOCK_DB_ETAPA_6 = threading.RLock()
_MEMORIA_CALIENTE_ETAPA_6: Dict[str, Dict[str, Any]] = {}
_ORDEN_LRU_ETAPA_6: deque = deque()
_ESTADISTICAS_CACHE_MEM: Dict[str, int] = {
    "hits_memoria": 0,
    "hits_sqlite": 0,
    "misses": 0,
    "inserciones": 0,
    "invalidaciones": 0,
    "expiraciones": 0,
    "evicciones_lru": 0,
}


@dataclass
class EntradaCacheFractal:
    clave: str
    huella_canonica: str
    huella_esqueleto: str
    origen: str
    etiqueta: str
    valor_texto: str
    metadatos: Dict[str, Any]
    tamano_bytes: int
    ttl_segundos: int
    creado_utc: str
    expira_utc: str
    expira_epoch: float
    ultimo_acceso_utc: str
    hits: int = 0


@dataclass
class ResultadoConsultaCache:
    encontrado: bool
    capa_origen: str
    expirado: bool
    clave: str
    hits_actuales: int
    entrada: Optional[Dict[str, Any]]
    consultado_utc: str


@dataclass
class ResumenMetricasCache:
    etapa: int
    archivo_db: str
    entradas_en_memoria: int
    max_entradas_memoria: int
    bytes_en_memoria: int
    max_bytes_memoria: int
    total_entradas_sqlite: int
    hits_memoria: int
    hits_sqlite: int
    misses: int
    tasa_acierto_pct: float
    inserciones: int
    invalidaciones: int
    expiraciones: int
    evicciones_lru: int
    generado_utc: str


# ==============================================================================
# UTILIDADES DE TIEMPO Y TAMANO PARA CACHE FRACTAL
# ==============================================================================

def _epoch_ahora() -> float:
    """Retorna timestamp epoch actual en segundos flotantes."""
    return time.time()


def _epoch_a_iso_utc(epoch_val: float) -> str:
    """Convierte un timestamp epoch a formato ISO-8601 UTC."""
    return datetime.fromtimestamp(max(0.0, float(epoch_val)), tz=timezone.utc).isoformat()


def _estimar_bytes_entrada(clave: str, valor_texto: str, metadatos: Dict[str, Any]) -> int:
    """Calcula una estimacion segura de bytes ocupados por una entrada de cache."""
    try:
        meta_str = json.dumps(metadatos or {}, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError):
        meta_str = "{}"
    total = (
        len(clave.encode("utf-8"))
        + len(valor_texto.encode("utf-8"))
        + len(meta_str.encode("utf-8"))
        + 128
    )
    return max(128, int(total))


def _bytes_totales_memoria_cache() -> int:
    """Suma los bytes estimados de todas las entradas vigentes en RAM."""
    return sum(int(item.get("tamano_bytes", 0)) for item in _MEMORIA_CALIENTE_ETAPA_6.values())


def _construir_clave_cache(
    clave_o_texto: Any,
    huella_canonica: Optional[str] = None,
    huella_esqueleto: Optional[str] = None,
) -> Tuple[str, str, str]:
    """Genera clave normalizada y huellas asociadas para la cache fractal."""
    raw = str(clave_o_texto or "").strip()
    norm = analizar_y_normalizar_texto(raw)
    ext = extraer_esqueleto_y_variables(norm.texto_limpio)

    h_canon = str(huella_canonica or norm.huella_canonica).strip().lower()
    h_esq = str(huella_esqueleto or ext.huella_esqueleto).strip().lower()

    if raw.startswith("cpf_cache:") and len(raw) > 12:
        clave_final = raw[:128]
    elif norm.texto_canonico:
        clave_final = f"cpf_cache:{h_canon[:24]}:{h_esq[:12]}"
    else:
        clave_final = f"cpf_cache:{calcular_sha256_texto(raw)[:24]}"

    return clave_final, h_canon, h_esq


# ==============================================================================
# PERSISTENCIA SQLITE DE CACHE FRACTAL (ETAPA 6)
# ==============================================================================

def _abrir_conexion_sqlite_etapa6() -> sqlite3.Connection:
    """Abre conexion SQLite dedicada a cache fractal en modo WAL."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_6),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa6(conn: sqlite3.Connection) -> None:
    """Crea tabla e indices de cache fractal persistente en SQLite."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS cache_fractal_etapa6 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            clave TEXT NOT NULL UNIQUE,
            huella_canonica TEXT NOT NULL DEFAULT '',
            huella_esqueleto TEXT NOT NULL DEFAULT '',
            origen TEXT NOT NULL DEFAULT 'general',
            etiqueta TEXT NOT NULL DEFAULT 'cache_etapa6',
            valor_texto TEXT NOT NULL,
            metadatos_json TEXT NOT NULL DEFAULT '{}',
            tamano_bytes INTEGER NOT NULL DEFAULT 0,
            ttl_segundos INTEGER NOT NULL DEFAULT 3600,
            expira_epoch REAL NOT NULL DEFAULT 0.0,
            hits INTEGER NOT NULL DEFAULT 0,
            creado_utc TEXT NOT NULL,
            expira_utc TEXT NOT NULL,
            ultimo_acceso_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_cache6_clave
        ON cache_fractal_etapa6 (clave);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_cache6_expira
        ON cache_fractal_etapa6 (expira_epoch);
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_cache6_origen
        ON cache_fractal_etapa6 (origen, hits DESC);
        """
    )
    conn.commit()


def inicializar_base_etapa_6() -> Dict[str, Any]:
    """Inicializa base SQLite de cache fractal y limpia entradas expiradas."""
    depuracion = depurar_expiradas_etapa_6()
    with _LOCK_DB_ETAPA_6:
        conn = _abrir_conexion_sqlite_etapa6()
        try:
            _crear_esquema_sqlite_etapa6(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_sqlite = conn.execute(
                "SELECT COUNT(*) FROM cache_fractal_etapa6;"
            ).fetchone()[0]
        finally:
            conn.close()

    with _LOCK_CACHE_ETAPA_6:
        en_ram = len(_MEMORIA_CALIENTE_ETAPA_6)
        bytes_ram = _bytes_totales_memoria_cache()

    info = {
        "etapa": ETAPA_SEXTA,
        "archivo_db": str(DB_FILE_ETAPA_6),
        "existe_db": DB_FILE_ETAPA_6.exists(),
        "tamano_bytes": DB_FILE_ETAPA_6.stat().st_size if DB_FILE_ETAPA_6.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "entradas_en_memoria": en_ram,
        "bytes_en_memoria": bytes_ram,
        "total_entradas_sqlite": int(total_sqlite),
        "depuracion_inicial": depuracion,
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_SEXTA} cache fractal lista (ram={en_ram}, "
            f"sqlite={info['total_entradas_sqlite']})."
        ),
        nivel="INFO",
        categoria="CACHE_ETAPA6",
        metadatos=info,
    )
    return info


def _fila_a_dict_cache(fila: sqlite3.Row) -> Dict[str, Any]:
    """Convierte una fila SQLite de `cache_fractal_etapa6` en diccionario."""
    try:
        meta = json.loads(fila["metadatos_json"])
        if not isinstance(meta, dict):
            meta = {}
    except (TypeError, ValueError):
        meta = {}

    return {
        "clave": str(fila["clave"]),
        "huella_canonica": str(fila["huella_canonica"]),
        "huella_esqueleto": str(fila["huella_esqueleto"]),
        "origen": str(fila["origen"]),
        "etiqueta": str(fila["etiqueta"]),
        "valor_texto": str(fila["valor_texto"]),
        "metadatos": meta,
        "tamano_bytes": int(fila["tamano_bytes"]),
        "ttl_segundos": int(fila["ttl_segundos"]),
        "creado_utc": str(fila["creado_utc"]),
        "expira_utc": str(fila["expira_utc"]),
        "expira_epoch": float(fila["expira_epoch"]),
        "ultimo_acceso_utc": str(fila["ultimo_acceso_utc"]),
        "hits": int(fila["hits"]),
    }


def _tocar_lru_memoria(clave: str) -> None:
    """Mueve `clave` al extremo mas reciente del orden LRU en RAM."""
    while clave in _ORDEN_LRU_ETAPA_6:
        try:
            _ORDEN_LRU_ETAPA_6.remove(clave)
        except ValueError:
            break
    _ORDEN_LRU_ETAPA_6.append(clave)


def _evictar_si_excede_presupuesto(bytes_entrantes: int) -> int:
    """Expulsa entradas antiguas por LRU si se supera el limite de RAM o entradas."""
    expulsadas = 0
    while (
        len(_MEMORIA_CALIENTE_ETAPA_6) >= MAX_ENTRADAS_CACHE_MEMORIA
        or (_bytes_totales_memoria_cache() + bytes_entrantes) > MAX_BYTES_CACHE_MEMORIA
    ) and _ORDEN_LRU_ETAPA_6:
        mas_antigua = _ORDEN_LRU_ETAPA_6.popleft()
        if mas_antigua in _MEMORIA_CALIENTE_ETAPA_6:
            del _MEMORIA_CALIENTE_ETAPA_6[mas_antigua]
            expulsadas += 1
            _ESTADISTICAS_CACHE_MEM["evicciones_lru"] += 1
    return expulsadas


def depurar_expiradas_etapa_6() -> Dict[str, Any]:
    """Elimina entradas caducadas tanto en memoria RAM como en SQLite."""
    ahora_ep = _epoch_ahora()
    expiradas_ram = 0
    expiradas_db = 0

    with _LOCK_CACHE_ETAPA_6:
        claves_caducadas = [
            k
            for k, v in _MEMORIA_CALIENTE_ETAPA_6.items()
            if float(v.get("expira_epoch", 0.0)) <= ahora_ep
        ]
        for k in claves_caducadas:
            del _MEMORIA_CALIENTE_ETAPA_6[k]
            expiradas_ram += 1
            _ESTADISTICAS_CACHE_MEM["expiraciones"] += 1
        if claves_caducadas:
            nuevo_orden = deque(x for x in _ORDEN_LRU_ETAPA_6 if x not in set(claves_caducadas))
            _ORDEN_LRU_ETAPA_6.clear()
            _ORDEN_LRU_ETAPA_6.extend(nuevo_orden)

    with _LOCK_DB_ETAPA_6:
        conn = _abrir_conexion_sqlite_etapa6()
        try:
            _crear_esquema_sqlite_etapa6(conn)
            cur = conn.execute(
                "DELETE FROM cache_fractal_etapa6 WHERE expira_epoch <= ?;",
                (ahora_ep,),
            )
            expiradas_db = int(cur.rowcount or 0)
            conn.commit()
        finally:
            conn.close()

    return {
        "depurado_utc": obtener_timestamp_utc(),
        "expiradas_ram": expiradas_ram,
        "expiradas_sqlite": expiradas_db,
    }


def guardar_en_cache_fractal_etapa_6(
    clave_o_texto: Any,
    valor_texto: Any,
    ttl_segundos: int = TTL_CACHE_SEGUNDOS_POR_DEFECTO,
    origen: str = "general",
    etiqueta: str = "cache_etapa6",
    metadatos: Optional[Dict[str, Any]] = None,
    persistir_sqlite: bool = True,
) -> Dict[str, Any]:
    """Guarda o actualiza una entrada en memoria caliente y opcionalmente en SQLite."""
    depurar_expiradas_etapa_6()

    ttl_seguro = parsear_entero_seguro(
        ttl_segundos,
        defecto=TTL_CACHE_SEGUNDOS_POR_DEFECTO,
        minimo=TTL_CACHE_MINIMO,
        maximo=TTL_CACHE_MAXIMO,
    )
    clave, h_canon, h_esq = _construir_clave_cache(clave_o_texto)
    valor_str = limpiar_texto_base(valor_texto) if not isinstance(valor_texto, (dict, list)) else json.dumps(
        valor_texto, ensure_ascii=False, separators=(",", ":")
    )
    origen_limpio = (str(origen or "general").strip() or "general")[:64]
    etiqueta_limpia = (str(etiqueta or "cache_etapa6").strip() or "cache_etapa6")[:64]
    meta_dict = dict(metadatos) if isinstance(metadatos, dict) else {}

    ahora_ep = _epoch_ahora()
    expira_ep = ahora_ep + float(ttl_seguro)
    ahora_iso = _epoch_a_iso_utc(ahora_ep)
    expira_iso = _epoch_a_iso_utc(expira_ep)
    tam_bytes = _estimar_bytes_entrada(clave, valor_str, meta_dict)

    entrada_dict = {
        "clave": clave,
        "huella_canonica": h_canon,
        "huella_esqueleto": h_esq,
        "origen": origen_limpio,
        "etiqueta": etiqueta_limpia,
        "valor_texto": valor_str,
        "metadatos": meta_dict,
        "tamano_bytes": tam_bytes,
        "ttl_segundos": ttl_seguro,
        "creado_utc": ahora_iso,
        "expira_utc": expira_iso,
        "expira_epoch": expira_ep,
        "ultimo_acceso_utc": ahora_iso,
        "hits": 0,
    }

    evictadas = 0
    with _LOCK_CACHE_ETAPA_6:
        evictadas = _evictar_si_excede_presupuesto(tam_bytes)
        _MEMORIA_CALIENTE_ETAPA_6[clave] = dict(entrada_dict)
        _tocar_lru_memoria(clave)
        _ESTADISTICAS_CACHE_MEM["inserciones"] += 1

    if persistir_sqlite:
        meta_json = json.dumps(meta_dict, ensure_ascii=False, separators=(",", ":"))
        with _LOCK_DB_ETAPA_6:
            conn = _abrir_conexion_sqlite_etapa6()
            try:
                _crear_esquema_sqlite_etapa6(conn)
                conn.execute(
                    """
                    INSERT INTO cache_fractal_etapa6 (
                        clave, huella_canonica, huella_esqueleto, origen, etiqueta,
                        valor_texto, metadatos_json, tamano_bytes, ttl_segundos,
                        expira_epoch, hits, creado_utc, expira_utc, ultimo_acceso_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
                    ON CONFLICT(clave) DO UPDATE SET
                        huella_canonica = excluded.huella_canonica,
                        huella_esqueleto = excluded.huella_esqueleto,
                        origen = excluded.origen,
                        etiqueta = excluded.etiqueta,
                        valor_texto = excluded.valor_texto,
                        metadatos_json = excluded.metadatos_json,
                        tamano_bytes = excluded.tamano_bytes,
                        ttl_segundos = excluded.ttl_segundos,
                        expira_epoch = excluded.expira_epoch,
                        expira_utc = excluded.expira_utc,
                        ultimo_acceso_utc = excluded.ultimo_acceso_utc;
                    """,
                    (
                        clave,
                        h_canon,
                        h_esq,
                        origen_limpio,
                        etiqueta_limpia,
                        valor_str,
                        meta_json,
                        tam_bytes,
                        ttl_seguro,
                        expira_ep,
                        ahora_iso,
                        expira_iso,
                        ahora_iso,
                    ),
                )
                conn.commit()
            finally:
                conn.close()

    escribir_evento_log(
        mensaje=f"Cache Etapa 6 guardada clave='{clave}' ttl={ttl_seguro}s bytes={tam_bytes}",
        nivel="INFO",
        categoria="CACHE_GUARDAR_ETAPA6",
        metadatos={"clave": clave, "ttl_segundos": ttl_seguro, "evicciones_lru": evictadas},
    )

    return {
        "guardado": True,
        "persistido_sqlite": persistir_sqlite,
        "evicciones_lru_en_operacion": evictadas,
        "entrada": entrada_dict,
    }


def consultar_cache_fractal_etapa_6(clave_o_texto: Any) -> ResultadoConsultaCache:
    """Busca primero en RAM caliente y luego en SQLite, actualizando hits y TTL."""
    clave, _, _ = _construir_clave_cache(clave_o_texto)
    ahora_ep = _epoch_ahora()
    ahora_iso = _epoch_a_iso_utc(ahora_ep)

    with _LOCK_CACHE_ETAPA_6:
        item_ram = _MEMORIA_CALIENTE_ETAPA_6.get(clave)
        if item_ram is not None:
            if float(item_ram.get("expira_epoch", 0.0)) <= ahora_ep:
                del _MEMORIA_CALIENTE_ETAPA_6[clave]
                _ESTADISTICAS_CACHE_MEM["expiraciones"] += 1
                _ESTADISTICAS_CACHE_MEM["misses"] += 1
                return ResultadoConsultaCache(
                    encontrado=False,
                    capa_origen="memoria_ram",
                    expirado=True,
                    clave=clave,
                    hits_actuales=0,
                    entrada=None,
                    consultado_utc=ahora_iso,
                )

            item_ram["hits"] = int(item_ram.get("hits", 0)) + 1
            item_ram["ultimo_acceso_utc"] = ahora_iso
            _tocar_lru_memoria(clave)
            _ESTADISTICAS_CACHE_MEM["hits_memoria"] += 1
            copia_ram = dict(item_ram)
            return ResultadoConsultaCache(
                encontrado=True,
                capa_origen="memoria_ram",
                expirado=False,
                clave=clave,
                hits_actuales=int(copia_ram["hits"]),
                entrada=copia_ram,
                consultado_utc=ahora_iso,
            )

    with _LOCK_DB_ETAPA_6:
        conn = _abrir_conexion_sqlite_etapa6()
        try:
            _crear_esquema_sqlite_etapa6(conn)
            fila = conn.execute(
                "SELECT * FROM cache_fractal_etapa6 WHERE clave = ? LIMIT 1;",
                (clave,),
            ).fetchone()

            if fila is None:
                with _LOCK_CACHE_ETAPA_6:
                    _ESTADISTICAS_CACHE_MEM["misses"] += 1
                return ResultadoConsultaCache(
                    encontrado=False,
                    capa_origen="ninguna",
                    expirado=False,
                    clave=clave,
                    hits_actuales=0,
                    entrada=None,
                    consultado_utc=ahora_iso,
                )

            if float(fila["expira_epoch"]) <= ahora_ep:
                conn.execute("DELETE FROM cache_fractal_etapa6 WHERE clave = ?;", (clave,))
                conn.commit()
                with _LOCK_CACHE_ETAPA_6:
                    _ESTADISTICAS_CACHE_MEM["expiraciones"] += 1
                    _ESTADISTICAS_CACHE_MEM["misses"] += 1
                return ResultadoConsultaCache(
                    encontrado=False,
                    capa_origen="sqlite",
                    expirado=True,
                    clave=clave,
                    hits_actuales=0,
                    entrada=None,
                    consultado_utc=ahora_iso,
                )

            nuevos_hits = int(fila["hits"]) + 1
            conn.execute(
                """
                UPDATE cache_fractal_etapa6
                SET hits = ?, ultimo_acceso_utc = ?
                WHERE clave = ?;
                """,
                (nuevos_hits, ahora_iso, clave),
            )
            conn.commit()
            entrada_db = _fila_a_dict_cache(fila)
            entrada_db["hits"] = nuevos_hits
            entrada_db["ultimo_acceso_utc"] = ahora_iso
        finally:
            conn.close()

    with _LOCK_CACHE_ETAPA_6:
        _evictar_si_excede_presupuesto(int(entrada_db.get("tamano_bytes", 256)))
        _MEMORIA_CALIENTE_ETAPA_6[clave] = dict(entrada_db)
        _tocar_lru_memoria(clave)
        _ESTADISTICAS_CACHE_MEM["hits_sqlite"] += 1

    return ResultadoConsultaCache(
        encontrado=True,
        capa_origen="sqlite_promovido_a_ram",
        expirado=False,
        clave=clave,
        hits_actuales=nuevos_hits,
        entrada=entrada_db,
        consultado_utc=ahora_iso,
    )


def invalidar_cache_fractal_etapa_6(
    clave_o_texto: Optional[Any] = None,
    origen_filtro: Optional[str] = None,
    limpiar_todo: bool = False,
) -> Dict[str, Any]:
    """Invalida una entrada especifica, por origen o toda la cache fractal."""
    eliminadas_ram = 0
    eliminadas_db = 0
    clave_objetivo: Optional[str] = None

    if clave_o_texto is not None and str(clave_o_texto).strip() != "":
        clave_objetivo, _, _ = _construir_clave_cache(clave_o_texto)

    origen_limpio = str(origen_filtro).strip() if origen_filtro else ""

    with _LOCK_CACHE_ETAPA_6:
        if limpiar_todo:
            eliminadas_ram = len(_MEMORIA_CALIENTE_ETAPA_6)
            _MEMORIA_CALIENTE_ETAPA_6.clear()
            _ORDEN_LRU_ETAPA_6.clear()
        elif clave_objetivo:
            if clave_objetivo in _MEMORIA_CALIENTE_ETAPA_6:
                del _MEMORIA_CALIENTE_ETAPA_6[clave_objetivo]
                eliminadas_ram = 1
            nuevo_orden = deque(x for x in _ORDEN_LRU_ETAPA_6 if x != clave_objetivo)
            _ORDEN_LRU_ETAPA_6.clear()
            _ORDEN_LRU_ETAPA_6.extend(nuevo_orden)
        elif origen_limpio:
            claves_borrar = [
                k
                for k, v in _MEMORIA_CALIENTE_ETAPA_6.items()
                if str(v.get("origen", "")) == origen_limpio
            ]
            for k in claves_borrar:
                del _MEMORIA_CALIENTE_ETAPA_6[k]
                eliminadas_ram += 1
            conjunto_borrar = set(claves_borrar)
            nuevo_orden = deque(x for x in _ORDEN_LRU_ETAPA_6 if x not in conjunto_borrar)
            _ORDEN_LRU_ETAPA_6.clear()
            _ORDEN_LRU_ETAPA_6.extend(nuevo_orden)

        _ESTADISTICAS_CACHE_MEM["invalidaciones"] += eliminadas_ram

    with _LOCK_DB_ETAPA_6:
        conn = _abrir_conexion_sqlite_etapa6()
        try:
            _crear_esquema_sqlite_etapa6(conn)
            if limpiar_todo:
                cur = conn.execute("DELETE FROM cache_fractal_etapa6;")
            elif clave_objetivo:
                cur = conn.execute(
                    "DELETE FROM cache_fractal_etapa6 WHERE clave = ?;",
                    (clave_objetivo,),
                )
            elif origen_limpio:
                cur = conn.execute(
                    "DELETE FROM cache_fractal_etapa6 WHERE origen = ?;",
                    (origen_limpio,),
                )
            else:
                cur = None
            eliminadas_db = int(cur.rowcount or 0) if cur is not None else 0
            conn.commit()
        finally:
            conn.close()

    escribir_auditoria(
        accion="INVALIDACION_CACHE_ETAPA6",
        detalle=f"RAM={eliminadas_ram}, SQLite={eliminadas_db}, todo={limpiar_todo}",
        metadatos={
            "clave": clave_objetivo,
            "origen": origen_limpio or None,
            "limpiar_todo": limpiar_todo,
        },
    )

    return {
        "invalidado_utc": obtener_timestamp_utc(),
        "clave_objetivo": clave_objetivo,
        "origen_filtro": origen_limpio or None,
        "limpiar_todo": limpiar_todo,
        "eliminadas_ram": eliminadas_ram,
        "eliminadas_sqlite": eliminadas_db,
    }


def promover_esqueleto_a_cache_etapa_6(
    esqueleto_id: Optional[int] = None,
    huella_esqueleto: Optional[str] = None,
    ttl_segundos: int = TTL_CACHE_SEGUNDOS_POR_DEFECTO,
) -> Optional[Dict[str, Any]]:
    """Promueve un esqueleto guardado en la Etapa 3 hacia la cache caliente."""
    if not DB_FILE_ETAPA_3.exists():
        return None

    h_limpia = str(huella_esqueleto or "").strip().lower()
    if esqueleto_id is None and not h_limpia:
        return None

    with _LOCK_DB_ETAPA_3:
        conn = _abrir_conexion_sqlite_etapa3()
        try:
            _crear_esquema_sqlite_etapa3(conn)
            if esqueleto_id is not None:
                fila = conn.execute(
                    "SELECT * FROM esqueletos_fractales WHERE id = ? LIMIT 1;",
                    (int(esqueleto_id),),
                ).fetchone()
            else:
                fila = conn.execute(
                    "SELECT * FROM esqueletos_fractales WHERE huella_esqueleto = ? LIMIT 1;",
                    (h_limpia,),
                ).fetchone()
            if fila is None:
                return None
        finally:
            conn.close()

    clave_promovida = f"cpf_cache:esq_{int(fila['id'])}_{str(fila['huella_esqueleto'])[:14]}"
    return guardar_en_cache_fractal_etapa_6(
        clave_o_texto=clave_promovida,
        valor_texto=str(fila["esqueleto_texto"]),
        ttl_segundos=ttl_segundos,
        origen="promocion_etapa3",
        etiqueta=f"esqueleto_id_{int(fila['id'])}",
        metadatos={
            "esqueleto_id": int(fila["id"]),
            "huella_esqueleto": str(fila["huella_esqueleto"]),
            "cantidad_slots": int(fila["cantidad_slots"]),
        },
        persistir_sqlite=True,
    )


def obtener_metricas_cache_etapa_6(limite_muestra: int = DEFAULT_CACHE_CONSULTA) -> ResumenMetricasCache:
    """Calcula estadisticas globales de aciertos, memoria y persistencia de cache."""
    depurar_expiradas_etapa_6()
    limite_seguro = parsear_entero_seguro(
        limite_muestra,
        defecto=DEFAULT_CACHE_CONSULTA,
        minimo=1,
        maximo=MAX_CACHE_CONSULTA,
    )

    with _LOCK_DB_ETAPA_6:
        conn = _abrir_conexion_sqlite_etapa6()
        try:
            _crear_esquema_sqlite_etapa6(conn)
            total_db = conn.execute(
                "SELECT COUNT(*) FROM cache_fractal_etapa6;"
            ).fetchone()[0]
            _ = conn.execute(
                "SELECT clave FROM cache_fractal_etapa6 ORDER BY hits DESC, id DESC LIMIT ?;",
                (limite_seguro,),
            ).fetchall()
        finally:
            conn.close()

    with _LOCK_CACHE_ETAPA_6:
        hits_ram = int(_ESTADISTICAS_CACHE_MEM["hits_memoria"])
        hits_db = int(_ESTADISTICAS_CACHE_MEM["hits_sqlite"])
        misses = int(_ESTADISTICAS_CACHE_MEM["misses"])
        total_hits = hits_ram + hits_db
        total_consultas = total_hits + misses
        tasa_acierto = round((total_hits / total_consultas) * 100.0, 2) if total_consultas > 0 else 0.0

        return ResumenMetricasCache(
            etapa=ETAPA_SEXTA,
            archivo_db=str(DB_FILE_ETAPA_6),
            entradas_en_memoria=len(_MEMORIA_CALIENTE_ETAPA_6),
            max_entradas_memoria=MAX_ENTRADAS_CACHE_MEMORIA,
            bytes_en_memoria=_bytes_totales_memoria_cache(),
            max_bytes_memoria=MAX_BYTES_CACHE_MEMORIA,
            total_entradas_sqlite=int(total_db),
            hits_memoria=hits_ram,
            hits_sqlite=hits_db,
            misses=misses,
            tasa_acierto_pct=tasa_acierto,
            inserciones=int(_ESTADISTICAS_CACHE_MEM["inserciones"]),
            invalidaciones=int(_ESTADISTICAS_CACHE_MEM["invalidaciones"]),
            expiraciones=int(_ESTADISTICAS_CACHE_MEM["expiraciones"]),
            evicciones_lru=int(_ESTADISTICAS_CACHE_MEM["evicciones_lru"]),
            generado_utc=obtener_timestamp_utc(),
        )


ESTADO_ETAPA_6: Dict[str, Any] = inicializar_base_etapa_6()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 6
# ==============================================================================

@app.route("/etapa-6", methods=["GET"])
def ruta_etapa_6():
    """Devuelve metricas y estado de la cache fractal de la Etapa 6."""
    metricas = obtener_metricas_cache_etapa_6()
    with _LOCK_CACHE_ETAPA_6:
        muestra_ram = [
            {
                "clave": v.get("clave"),
                "origen": v.get("origen"),
                "hits": v.get("hits"),
                "tamano_bytes": v.get("tamano_bytes"),
                "expira_utc": v.get("expira_utc"),
            }
            for v in list(_MEMORIA_CALIENTE_ETAPA_6.values())[-15:]
        ]

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEXTA,
            "metricas": asdict(metricas),
            "muestra_memoria_caliente": muestra_ram,
            "rutas_etapa_6": [
                "/etapa-6",
                "/etapa-6/guardar",
                "/etapa-6/consultar",
                "/etapa-6/invalidar",
                "/etapa-6/promover",
            ],
        }
    )


@app.route("/etapa-6/guardar", methods=["POST", "GET"])
def ruta_guardar_cache_etapa_6():
    """Guarda un valor en la cache fractal (RAM + SQLite opcional)."""
    clave = ""
    valor = ""
    ttl = TTL_CACHE_SEGUNDOS_POR_DEFECTO
    origen = "api"
    etiqueta = "cache_etapa6"
    meta: Dict[str, Any] = {}
    persistir = True

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            clave = str(datos.get("clave") or datos.get("texto") or "")
            valor = datos.get("valor", datos.get("texto", ""))
            ttl = parsear_entero_seguro(datos.get("ttl_segundos"), TTL_CACHE_SEGUNDOS_POR_DEFECTO)
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "cache_etapa6"))
            if isinstance(datos.get("metadatos"), dict):
                meta = datos.get("metadatos")
            if "persistir_sqlite" in datos:
                persistir = bool(datos.get("persistir_sqlite"))
    else:
        clave = str(request.args.get("clave") or request.args.get("texto") or "")
        valor = str(request.args.get("valor") or request.args.get("texto") or "")
        ttl = parsear_entero_seguro(request.args.get("ttl_segundos"), TTL_CACHE_SEGUNDOS_POR_DEFECTO)
        origen = str(request.args.get("origen", "query"))

    if not clave.strip() or str(valor).strip() == "":
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_SEXTA,
                "mensaje": "Debes enviar 'clave' (o 'texto') y 'valor' no vacios.",
            },
            codigo_http=400,
        )

    resultado = guardar_en_cache_fractal_etapa_6(
        clave_o_texto=clave,
        valor_texto=valor,
        ttl_segundos=ttl,
        origen=origen,
        etiqueta=etiqueta,
        metadatos=meta,
        persistir_sqlite=persistir,
    )
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEXTA,
            "resultado": resultado,
        }
    )


@app.route("/etapa-6/consultar", methods=["POST", "GET"])
def ruta_consultar_cache_etapa_6():
    """Consulta una entrada en cache por clave o texto normalizado."""
    consulta_raw = ""
    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            consulta_raw = str(datos.get("clave") or datos.get("texto") or "")
    else:
        consulta_raw = str(request.args.get("clave") or request.args.get("texto") or "")

    if not consulta_raw.strip():
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_SEXTA,
                "mensaje": "Debes enviar 'clave' o 'texto' para consultar la cache.",
            },
            codigo_http=400,
        )

    res = consultar_cache_fractal_etapa_6(consulta_raw)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEXTA,
            "consulta": asdict(res),
        }
    )


@app.route("/etapa-6/invalidar", methods=["POST", "GET"])
def ruta_invalidar_cache_etapa_6():
    """Invalida entradas de cache por clave/texto, por origen o en su totalidad."""
    clave_raw = None
    origen_raw = None
    limpiar_todo = False

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            clave_raw = datos.get("clave") or datos.get("texto")
            origen_raw = datos.get("origen")
            limpiar_todo = bool(datos.get("limpiar_todo", False))
    else:
        clave_raw = request.args.get("clave") or request.args.get("texto")
        origen_raw = request.args.get("origen")
        limpiar_todo = str(request.args.get("limpiar_todo", "0")).strip().lower() in (
            "1",
            "true",
            "yes",
            "si",
        )

    if not limpiar_todo and not clave_raw and not origen_raw:
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_SEXTA,
                "mensaje": "Indica 'clave'/'texto', 'origen' o 'limpiar_todo=true'.",
            },
            codigo_http=400,
        )

    resultado = invalidar_cache_fractal_etapa_6(
        clave_o_texto=clave_raw,
        origen_filtro=origen_raw,
        limpiar_todo=limpiar_todo,
    )
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEXTA,
            "invalidacion": resultado,
        }
    )


@app.route("/etapa-6/promover", methods=["POST", "GET"])
def ruta_promover_cache_etapa_6():
    """Promueve un esqueleto de la Etapa 3 a la cache fractal caliente."""
    esq_id_raw = None
    huella_raw = None
    ttl = TTL_CACHE_SEGUNDOS_POR_DEFECTO

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            esq_id_raw = datos.get("esqueleto_id")
            huella_raw = datos.get("huella_esqueleto")
            ttl = parsear_entero_seguro(datos.get("ttl_segundos"), TTL_CACHE_SEGUNDOS_POR_DEFECTO)
    else:
        esq_id_raw = request.args.get("esqueleto_id")
        huella_raw = request.args.get("huella_esqueleto")
        ttl = parsear_entero_seguro(request.args.get("ttl_segundos"), TTL_CACHE_SEGUNDOS_POR_DEFECTO)

    id_esq: Optional[int] = None
    if esq_id_raw is not None and str(esq_id_raw).strip() != "":
        id_esq = parsear_entero_seguro(esq_id_raw, defecto=-1, minimo=1)
        if id_esq == -1:
            return _responder_json(
                {
                    "estado": "error",
                    "codigo": 400,
                    "etapa": ETAPA_SEXTA,
                    "mensaje": "El parametro 'esqueleto_id' debe ser entero positivo.",
                },
                codigo_http=400,
            )

    promovido = promover_esqueleto_a_cache_etapa_6(
        esqueleto_id=id_esq,
        huella_esqueleto=str(huella_raw or ""),
        ttl_segundos=ttl,
    )
    if promovido is None:
        return _responder_json(
            {
                "estado": "error",
                "codigo": 404,
                "etapa": ETAPA_SEXTA,
                "mensaje": "No se encontro el esqueleto indicado en la Etapa 3 para promover.",
            },
            codigo_http=404,
        )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEXTA,
            "promocion": promovido,
        }
    )
from collections import deque

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 7: TELEMETRIA, METRICAS GLOBALES Y CIERRE DE BLOQUE 1
# ==============================================================================
# Modulo de la Etapa 7 del motor C-Pro-Fractal.
# Disenado para insertarse ARRIBA del bloque `if __name__ == "__main__":`
# de `app.py` (sin repetir `if __name__`).
#
# Responsabilidades de esta etapa:
#   1. Consolidar telemetria y metricas del Bloque 1 (Etapas 1 a 7) unificando
#      datos de estructura, SQLite (bloques, esqueletos, decisiones RACM,
#      lotes de chunks y cache fractal) y uso de recursos del proceso.
#   2. Registrar instantaneas (snapshots) de telemetria en SQLite
#      (`telemetria_bloque1_etapa7`) y en memoria reciente para seguimiento
#      operativo en instancias ligeras.
#   3. Generar reportes consolidados de ahorro acumulado, distribucion de rutas
#      y salud general de las primeras 7 etapas.
#   4. Exponer rutas HTTP `/etapa-7`, `/etapa-7/telemetria`,
#      `/etapa-7/consolidar` y `/etapa-7/historial` integradas con los logs
#      y auditoria de la Etapa 1.
# ==============================================================================

ETAPA_SEPTIMA: int = 7
BLOQUE_CERRADO: int = 1
DB_FILE_ETAPA_7: Path = DATA_DIR / "c_pro_fractal_etapa7.sqlite3"

MAX_HISTORIAL_TELEMETRIA_ETAPA_7: int = 200
DEFAULT_HISTORIAL_TELEMETRIA_ETAPA_7: int = 25
MAX_MEMORIA_TELEMETRIA_ETAPA_7: int = 100

_LOCK_DB_ETAPA_7 = threading.RLock()
_VENTANA_TELEMETRIA_ETAPA_7: deque = deque(maxlen=MAX_MEMORIA_TELEMETRIA_ETAPA_7)


@dataclass
class MetricasSubsistemaEtapa7:
    etapa: int
    nombre: str
    disponible: bool
    archivo_db: Optional[str]
    existe_db: bool
    tamano_bytes: int
    contadores: Dict[str, Any]


@dataclass
class ConsolidadoBloque1Etapa7:
    proyecto: str
    codigo_interno: str
    version: str
    etapa_actual: int
    bloque_actual: int
    etapas_completadas_en_bloque: int
    estado_general_bloque: str
    generado_utc: str
    uptime_segundos: float
    memoria_proceso_rss_bytes: Optional[int]
    ahorro_total_chars_estimado: int
    promedio_ahorro_racm_pct: float
    total_operaciones_registradas: int
    subsistemas: Dict[str, Dict[str, Any]]
    siguiente_bloque: Dict[str, Any]


@dataclass
class RegistroTelemetriaSQLite:
    id: int
    origen: str
    etiqueta: str
    estado_general_bloque: str
    ahorro_total_chars_estimado: int
    promedio_ahorro_racm_pct: float
    total_operaciones_registradas: int
    registrado_utc: str


# ==============================================================================
# RECOLECCION DE TELEMETRIA POR SUBSISTEMA (ETAPAS 1 A 6)
# ==============================================================================

def _obtener_rss_proceso_bytes() -> Optional[int]:
    """Intenta leer el RSS del proceso actual de forma portable y segura."""
    try:
        import resource

        rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if rss_kb and int(rss_kb) > 0:
            if sys.platform.startswith("darwin"):
                return int(rss_kb)
            return int(rss_kb) * 1024
    except (ImportError, OSError, ValueError):
        pass

    estado_proc = Path("/proc/self/status")
    if estado_proc.exists():
        try:
            for linea in estado_proc.read_text(encoding="utf-8", errors="ignore").splitlines():
                if linea.startswith("VmRSS:"):
                    partes = linea.split()
                    if len(partes) >= 2:
                        return int(partes[1]) * 1024
        except (OSError, ValueError):
            pass

    return None


def _consultar_metricas_etapa_1() -> MetricasSubsistemaEtapa7:
    """Recolecta estado de estructura, directorios y registros de la Etapa 1."""
    resumen_e1 = construir_resumen_etapa_1()
    dirs_ok = sum(
        1
        for d in resumen_e1.directorios
        if d.get("existe_actual") and d.get("escribible") and d.get("prueba_escritura_ok")
    )
    tam_logs = 0
    for ruta_log in (BOOT_LOG_FILE, AUDIT_LOG_FILE):
        if ruta_log.exists():
            try:
                tam_logs += int(ruta_log.stat().st_size)
            except OSError:
                pass

    return MetricasSubsistemaEtapa7(
        etapa=1,
        nombre="estructura_y_diagnostico",
        disponible=resumen_e1.estado_general != "error_critico",
        archivo_db=None,
        existe_db=False,
        tamano_bytes=tam_logs,
        contadores={
            "estado_general": resumen_e1.estado_general,
            "directorios_operativos": dirs_ok,
            "directorios_total": len(resumen_e1.directorios),
            "bytes_logs": tam_logs,
        },
    )


def _consultar_metricas_etapa_2() -> MetricasSubsistemaEtapa7:
    """Recolecta contadores y ahorro de caracteres de la Etapa 2."""
    existe = DB_FILE_ETAPA_2.exists()
    tam_db = int(DB_FILE_ETAPA_2.stat().st_size) if existe else 0
    total_bloques = 0
    suma_frec = 0
    ahorro_chars = 0
    total_eventos = 0

    if existe:
        with _LOCK_DB_ETAPA_2:
            conn = _abrir_conexion_sqlite_etapa2()
            try:
                _crear_esquema_sqlite_etapa2(conn)
                fila = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_bloques,
                        COALESCE(SUM(frecuencia_uso), 0) AS suma_frec,
                        COALESCE(SUM(ahorro_estimado_chars), 0) AS ahorro_chars
                    FROM bloques_memoria;
                    """
                ).fetchone()
                ev_fila = conn.execute(
                    "SELECT COUNT(*) AS total_ev FROM eventos_ingesta_etapa2;"
                ).fetchone()
                total_bloques = int(fila["total_bloques"])
                suma_frec = int(fila["suma_frec"])
                ahorro_chars = int(fila["ahorro_chars"])
                total_eventos = int(ev_fila["total_ev"])
            finally:
                conn.close()

    return MetricasSubsistemaEtapa7(
        etapa=2,
        nombre="normalizacion_y_bloques_sqlite",
        disponible=True,
        archivo_db=str(DB_FILE_ETAPA_2),
        existe_db=existe,
        tamano_bytes=tam_db,
        contadores={
            "total_bloques_unicos": total_bloques,
            "suma_frecuencias_uso": suma_frec,
            "total_eventos_ingesta": total_eventos,
            "ahorro_chars_bloques": ahorro_chars,
        },
    )


def _consultar_metricas_etapa_3() -> MetricasSubsistemaEtapa7:
    """Recolecta contadores de esqueletos fractales e instancias de la Etapa 3."""
    existe = DB_FILE_ETAPA_3.exists()
    tam_db = int(DB_FILE_ETAPA_3.stat().st_size) if existe else 0
    total_esq = 0
    suma_coincidencias = 0
    suma_ensamblajes = 0
    ahorro_chars = 0
    total_instancias = 0

    if existe:
        with _LOCK_DB_ETAPA_3:
            conn = _abrir_conexion_sqlite_etapa3()
            try:
                _crear_esquema_sqlite_etapa3(conn)
                fila = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_esq,
                        COALESCE(SUM(veces_coincidio), 0) AS suma_coinc,
                        COALESCE(SUM(veces_ensamblado), 0) AS suma_ens,
                        COALESCE(SUM(ahorro_chars_estimado), 0) AS ahorro_chars
                    FROM esqueletos_fractales;
                    """
                ).fetchone()
                inst_fila = conn.execute(
                    "SELECT COUNT(*) AS total_inst FROM instancias_esqueleto;"
                ).fetchone()
                total_esq = int(fila["total_esq"])
                suma_coincidencias = int(fila["suma_coinc"])
                suma_ensamblajes = int(fila["suma_ens"])
                ahorro_chars = int(fila["ahorro_chars"])
                total_instancias = int(inst_fila["total_inst"])
            finally:
                conn.close()

    return MetricasSubsistemaEtapa7(
        etapa=3,
        nombre="esqueletos_y_ensamblaje_fractal",
        disponible=True,
        archivo_db=str(DB_FILE_ETAPA_3),
        existe_db=existe,
        tamano_bytes=tam_db,
        contadores={
            "total_esqueletos_unicos": total_esq,
            "total_instancias_registradas": total_instancias,
            "suma_coincidencias": suma_coincidencias,
            "suma_ensamblajes": suma_ensamblajes,
            "ahorro_chars_esqueletos": ahorro_chars,
        },
    )


def _consultar_metricas_etapa_4() -> MetricasSubsistemaEtapa7:
    """Recolecta decisiones RACM, distribucion y promedio de ahorro de la Etapa 4."""
    existe = DB_FILE_ETAPA_4.exists()
    tam_db = int(DB_FILE_ETAPA_4.stat().st_size) if existe else 0
    total_dec = 0
    promedio_ahorro = 0.0
    promedio_comp = 0.0
    por_ruta: Dict[str, int] = {}

    if existe:
        with _LOCK_DB_ETAPA_4:
            conn = _abrir_conexion_sqlite_etapa4()
            try:
                _crear_esquema_sqlite_etapa4(conn)
                agg = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_dec,
                        COALESCE(AVG(ahorro_esfuerzo_pct), 0.0) AS prom_ahorro,
                        COALESCE(AVG(puntaje_complejidad), 0.0) AS prom_comp
                    FROM decisiones_racm;
                    """
                ).fetchone()
                filas_r = conn.execute(
                    """
                    SELECT ruta_elegida, COUNT(*) AS cnt
                    FROM decisiones_racm
                    GROUP BY ruta_elegida;
                    """
                ).fetchall()
                total_dec = int(agg["total_dec"])
                promedio_ahorro = round(float(agg["prom_ahorro"]), 2)
                promedio_comp = round(float(agg["prom_comp"]), 2)
                por_ruta = {str(r["ruta_elegida"]): int(r["cnt"]) for r in filas_r}
            finally:
                conn.close()

    return MetricasSubsistemaEtapa7(
        etapa=4,
        nombre="enrutamiento_racm",
        disponible=True,
        archivo_db=str(DB_FILE_ETAPA_4),
        existe_db=existe,
        tamano_bytes=tam_db,
        contadores={
            "total_decisiones_racm": total_dec,
            "promedio_ahorro_esfuerzo_pct": promedio_ahorro,
            "promedio_puntaje_complejidad": promedio_comp,
            "decisiones_por_ruta": por_ruta,
        },
    )


def _consultar_metricas_etapa_5() -> MetricasSubsistemaEtapa7:
    """Recolecta lotes y fragmentos persistidos de la Etapa 5."""
    existe = DB_FILE_ETAPA_5.exists()
    tam_db = int(DB_FILE_ETAPA_5.stat().st_size) if existe else 0
    total_lotes = 0
    total_frags = 0
    chars_lotes = 0

    if existe:
        with _LOCK_DB_ETAPA_5:
            conn = _abrir_conexion_sqlite_etapa5()
            try:
                _crear_esquema_sqlite_etapa5(conn)
                l_fila = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_lotes,
                        COALESCE(SUM(longitud_total_chars), 0) AS chars_lotes
                    FROM lotes_chunk_etapa5;
                    """
                ).fetchone()
                f_fila = conn.execute(
                    "SELECT COUNT(*) AS total_frags FROM fragmentos_chunk_etapa5;"
                ).fetchone()
                total_lotes = int(l_fila["total_lotes"])
                chars_lotes = int(l_fila["chars_lotes"])
                total_frags = int(f_fila["total_frags"])
            finally:
                conn.close()

    return MetricasSubsistemaEtapa7(
        etapa=5,
        nombre="segmentacion_chunks_y_memoria",
        disponible=True,
        archivo_db=str(DB_FILE_ETAPA_5),
        existe_db=existe,
        tamano_bytes=tam_db,
        contadores={
            "total_lotes_chunk": total_lotes,
            "total_fragmentos_guardados": total_frags,
            "total_chars_segmentados": chars_lotes,
        },
    )


def _consultar_metricas_etapa_6() -> MetricasSubsistemaEtapa7:
    """Recolecta metricas de cache caliente y persistida de la Etapa 6."""
    metricas_c6 = obtener_metricas_cache_etapa_6()
    existe = DB_FILE_ETAPA_6.exists()
    tam_db = int(DB_FILE_ETAPA_6.stat().st_size) if existe else 0

    return MetricasSubsistemaEtapa7(
        etapa=6,
        nombre="cache_fractal_y_memoria_caliente",
        disponible=True,
        archivo_db=str(DB_FILE_ETAPA_6),
        existe_db=existe,
        tamano_bytes=tam_db,
        contadores={
            "entradas_en_memoria": metricas_c6.entradas_en_memoria,
            "bytes_en_memoria": metricas_c6.bytes_en_memoria,
            "total_entradas_sqlite": metricas_c6.total_entradas_sqlite,
            "hits_memoria": metricas_c6.hits_memoria,
            "hits_sqlite": metricas_c6.hits_sqlite,
            "misses": metricas_c6.misses,
            "tasa_acierto_pct": metricas_c6.tasa_acierto_pct,
        },
    )


# ==============================================================================
# PERSISTENCIA Y CONSOLIDACION DE TELEMETRIA DEL BLOQUE 1 (ETAPA 7)
# ==============================================================================

def _abrir_conexion_sqlite_etapa7() -> sqlite3.Connection:
    """Abre conexion SQLite dedicada a telemetria consolidada en modo WAL."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_7),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa7(conn: sqlite3.Connection) -> None:
    """Crea tabla e indices de instantaneas de telemetria del Bloque 1."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS telemetria_bloque1_etapa7 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            origen TEXT NOT NULL DEFAULT 'sistema',
            etiqueta TEXT NOT NULL DEFAULT 'telemetria_etapa7',
            estado_general_bloque TEXT NOT NULL DEFAULT 'operativo',
            ahorro_total_chars_estimado INTEGER NOT NULL DEFAULT 0,
            promedio_ahorro_racm_pct REAL NOT NULL DEFAULT 0.0,
            total_operaciones_registradas INTEGER NOT NULL DEFAULT 0,
            resumen_json TEXT NOT NULL,
            registrado_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_telemetria7_fecha
        ON telemetria_bloque1_etapa7 (id DESC);
        """
    )
    conn.commit()


def construir_consolidado_bloque_1_etapa_7() -> ConsolidadoBloque1Etapa7:
    """Une las metricas de las Etapas 1 a 6 en un reporte del Bloque 1."""
    m1 = _consultar_metricas_etapa_1()
    m2 = _consultar_metricas_etapa_2()
    m3 = _consultar_metricas_etapa_3()
    m4 = _consultar_metricas_etapa_4()
    m5 = _consultar_metricas_etapa_5()
    m6 = _consultar_metricas_etapa_6()

    ahorro_chars = int(m2.contadores.get("ahorro_chars_bloques", 0)) + int(
        m3.contadores.get("ahorro_chars_esqueletos", 0)
    )
    promedio_racm = float(m4.contadores.get("promedio_ahorro_esfuerzo_pct", 0.0))

    total_ops = (
        int(m2.contadores.get("total_eventos_ingesta", 0))
        + int(m3.contadores.get("total_instancias_registradas", 0))
        + int(m4.contadores.get("total_decisiones_racm", 0))
        + int(m5.contadores.get("total_lotes_chunk", 0))
        + int(m6.contadores.get("hits_memoria", 0))
        + int(m6.contadores.get("hits_sqlite", 0))
        + int(m6.contadores.get("misses", 0))
    )

    if not m1.disponible:
        estado_bloque = "error_critico"
    elif m1.contadores.get("estado_general") == "degradado":
        estado_bloque = "degradado"
    else:
        estado_bloque = "operativo_bloque_1"

    subsistemas_dict = {
        "etapa_1": asdict(m1),
        "etapa_2": asdict(m2),
        "etapa_3": asdict(m3),
        "etapa_4": asdict(m4),
        "etapa_5": asdict(m5),
        "etapa_6": asdict(m6),
    }

    return ConsolidadoBloque1Etapa7(
        proyecto=PROYECTO_NOMBRE,
        codigo_interno=PROYECTO_CODIGO_INTERNO,
        version=f"0.1.0-etapa{ETAPA_SEPTIMA}",
        etapa_actual=ETAPA_SEPTIMA,
        bloque_actual=BLOQUE_CERRADO,
        etapas_completadas_en_bloque=ETAPAS_POR_BLOQUE,
        estado_general_bloque=estado_bloque,
        generado_utc=obtener_timestamp_utc(),
        uptime_segundos=obtener_uptime_segundos(),
        memoria_proceso_rss_bytes=_obtener_rss_proceso_bytes(),
        ahorro_total_chars_estimado=ahorro_chars,
        promedio_ahorro_racm_pct=promedio_racm,
        total_operaciones_registradas=total_ops,
        subsistemas=subsistemas_dict,
        siguiente_bloque={
            "bloque": BLOQUE_CERRADO + 1,
            "etapa_inicial": ETAPA_SEPTIMA + 1,
            "estado": "listo_para_solicitud",
        },
    )


def guardar_instantanea_telemetria_etapa_7(
    origen: str = "sistema",
    etiqueta: str = "consolidado_bloque1",
) -> Dict[str, Any]:
    """Genera el consolidado del Bloque 1 y guarda una instantanea en SQLite."""
    consolidado = construir_consolidado_bloque_1_etapa_7()
    consolidado_dict = asdict(consolidado)
    origen_limpio = (str(origen or "sistema").strip() or "sistema")[:64]
    etiqueta_limpia = (str(etiqueta or "consolidado_bloque1").strip() or "consolidado_bloque1")[:64]
    ahora_utc = obtener_timestamp_utc()

    with _LOCK_DB_ETAPA_7:
        conn = _abrir_conexion_sqlite_etapa7()
        try:
            _crear_esquema_sqlite_etapa7(conn)
            cur = conn.execute(
                """
                INSERT INTO telemetria_bloque1_etapa7 (
                    origen,
                    etiqueta,
                    estado_general_bloque,
                    ahorro_total_chars_estimado,
                    promedio_ahorro_racm_pct,
                    total_operaciones_registradas,
                    resumen_json,
                    registrado_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    origen_limpio,
                    etiqueta_limpia,
                    consolidado.estado_general_bloque,
                    consolidado.ahorro_total_chars_estimado,
                    consolidado.promedio_ahorro_racm_pct,
                    consolidado.total_operaciones_registradas,
                    json.dumps(consolidado_dict, ensure_ascii=False),
                    ahora_utc,
                ),
            )
            snapshot_id = int(cur.lastrowid)
            conn.commit()
        finally:
            conn.close()

    entrada_reciente = {
        "snapshot_id": snapshot_id,
        "origen": origen_limpio,
        "etiqueta": etiqueta_limpia,
        "estado_general_bloque": consolidado.estado_general_bloque,
        "ahorro_total_chars_estimado": consolidado.ahorro_total_chars_estimado,
        "promedio_ahorro_racm_pct": consolidado.promedio_ahorro_racm_pct,
        "total_operaciones_registradas": consolidado.total_operaciones_registradas,
        "registrado_utc": ahora_utc,
    }
    _VENTANA_TELEMETRIA_ETAPA_7.append(entrada_reciente)

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_SEPTIMA} telemetria snapshot_id={snapshot_id} "
            f"ops={consolidado.total_operaciones_registradas} ahorro_chars={consolidado.ahorro_total_chars_estimado}"
        ),
        nivel="INFO",
        categoria="TELEMETRIA_ETAPA7",
        metadatos=entrada_reciente,
    )

    return {
        "snapshot_id": snapshot_id,
        "persistido_en": str(DB_FILE_ETAPA_7),
        "registrado_utc": ahora_utc,
        "consolidado": consolidado_dict,
    }


def inicializar_base_etapa_7() -> Dict[str, Any]:
    """Inicializa la base SQLite de la Etapa 7 y registra telemetria inicial."""
    with _LOCK_DB_ETAPA_7:
        conn = _abrir_conexion_sqlite_etapa7()
        try:
            _crear_esquema_sqlite_etapa7(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_snapshots = conn.execute(
                "SELECT COUNT(*) FROM telemetria_bloque1_etapa7;"
            ).fetchone()[0]
        finally:
            conn.close()

    info = {
        "etapa": ETAPA_SEPTIMA,
        "bloque_cerrado": BLOQUE_CERRADO,
        "archivo_db": str(DB_FILE_ETAPA_7),
        "existe_db": DB_FILE_ETAPA_7.exists(),
        "tamano_bytes": DB_FILE_ETAPA_7.stat().st_size if DB_FILE_ETAPA_7.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "total_snapshots_guardados": int(total_snapshots),
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_SEPTIMA} telemetria-SQLite lista en {DB_FILE_ETAPA_7.name} "
            f"(snapshots={info['total_snapshots_guardados']})."
        ),
        nivel="INFO",
        categoria="TELEMETRIA_INIT_ETAPA7",
        metadatos=info,
    )
    return info


def listar_historial_telemetria_etapa_7(
    limite: int = DEFAULT_HISTORIAL_TELEMETRIA_ETAPA_7,
) -> Dict[str, Any]:
    """Consulta instantaneas historicas de telemetria guardadas en SQLite."""
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_HISTORIAL_TELEMETRIA_ETAPA_7,
        minimo=1,
        maximo=MAX_HISTORIAL_TELEMETRIA_ETAPA_7,
    )

    with _LOCK_DB_ETAPA_7:
        conn = _abrir_conexion_sqlite_etapa7()
        try:
            _crear_esquema_sqlite_etapa7(conn)
            filas = conn.execute(
                """
                SELECT
                    id,
                    origen,
                    etiqueta,
                    estado_general_bloque,
                    ahorro_total_chars_estimado,
                    promedio_ahorro_racm_pct,
                    total_operaciones_registradas,
                    registrado_utc
                FROM telemetria_bloque1_etapa7
                ORDER BY id DESC
                LIMIT ?;
                """,
                (limite_seguro,),
            ).fetchall()
            total_fila = conn.execute(
                "SELECT COUNT(*) AS total FROM telemetria_bloque1_etapa7;"
            ).fetchone()
        finally:
            conn.close()

    registros = [
        asdict(
            RegistroTelemetriaSQLite(
                id=int(f["id"]),
                origen=str(f["origen"]),
                etiqueta=str(f["etiqueta"]),
                estado_general_bloque=str(f["estado_general_bloque"]),
                ahorro_total_chars_estimado=int(f["ahorro_total_chars_estimado"]),
                promedio_ahorro_racm_pct=float(f["promedio_ahorro_racm_pct"]),
                total_operaciones_registradas=int(f["total_operaciones_registradas"]),
                registrado_utc=str(f["registrado_utc"]),
            )
        )
        for f in filas
    ]

    return {
        "etapa": ETAPA_SEPTIMA,
        "archivo_db": str(DB_FILE_ETAPA_7),
        "limite_solicitado": limite_seguro,
        "total_snapshots_en_base": int(total_fila["total"]),
        "snapshots_devueltos": len(registros),
        "snapshots": registros,
    }


ESTADO_ETAPA_7: Dict[str, Any] = inicializar_base_etapa_7()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 7
# ==============================================================================

@app.route("/etapa-7", methods=["GET"])
def ruta_etapa_7():
    """Devuelve estado y resumen consolidado de cierre del Bloque 1 (Etapas 1-7)."""
    consolidado = construir_consolidado_bloque_1_etapa_7()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEPTIMA,
            "bloque": BLOQUE_CERRADO,
            "consolidado": asdict(consolidado),
            "ventana_reciente": list(_VENTANA_TELEMETRIA_ETAPA_7)[-15:],
            "rutas_etapa_7": [
                "/etapa-7",
                "/etapa-7/telemetria",
                "/etapa-7/consolidar",
                "/etapa-7/historial",
            ],
        }
    )


@app.route("/etapa-7/telemetria", methods=["GET"])
def ruta_telemetria_etapa_7():
    """Retorna telemetria detallada de las Etapas 1 a 6 sin escribir en BD."""
    consolidado = construir_consolidado_bloque_1_etapa_7()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEPTIMA,
            "persistido": False,
            "telemetria": asdict(consolidado),
        }
    )


@app.route("/etapa-7/consolidar", methods=["POST", "GET"])
def ruta_consolidar_etapa_7():
    """Genera y persiste una instantanea de telemetria del Bloque 1 en SQLite."""
    origen = "api"
    etiqueta = "consolidado_bloque1"

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "consolidado_bloque1"))
    else:
        origen = str(request.args.get("origen", "query"))
        etiqueta = str(request.args.get("etiqueta", "consolidado_bloque1"))

    guardado = guardar_instantanea_telemetria_etapa_7(
        origen=origen,
        etiqueta=etiqueta,
    )
    escribir_auditoria(
        accion="CONSOLIDACION_BLOQUE1_ETAPA7",
        detalle=(
            f"Snapshot_id={guardado['snapshot_id']}, "
            f"ops={guardado['consolidado'].get('total_operaciones_registradas')}, "
            f"ahorro_chars={guardado['consolidado'].get('ahorro_total_chars_estimado')}"
        ),
        metadatos={
            "snapshot_id": guardado["snapshot_id"],
            "origen": origen,
        },
    )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEPTIMA,
            "persistido": True,
            "resultado": guardado,
        }
    )


@app.route("/etapa-7/historial", methods=["GET"])
def ruta_historial_etapa_7():
    """Lista las instantaneas historicas de telemetria de la Etapa 7."""
    limite = request.args.get("limite", str(DEFAULT_HISTORIAL_TELEMETRIA_ETAPA_7))
    listado = listar_historial_telemetria_etapa_7(limite=limite)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_SEPTIMA,
            "consulta": listado,
        }
    )
from collections import deque

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 8: APERTURA DE BLOQUE 2, CLASIFICACION DE DOMINIOS
# ==============================================================================
# Modulo de la Etapa 8 del motor C-Pro-Fractal (inicio del Bloque 2).
# Disenado para insertarse ARRIBA del bloque `if __name__ == "__main__":`
# de `app.py` (sin repetir `if __name__`).
#
# Responsabilidades de esta etapa:
#   1. Abrir el Bloque 2 (Etapas 8 a 14) clasificando automaticamente cada
#      entrada o esqueleto en dominios semanticos/tecnicos ligeros (codigo,
#      datos_tabulares, geologia_energia, texto_operativo, consulta_general)
#      sin dependencias pesadas ni modelos externos.
#   2. Calcular pesos y afinidades por dominio para ajustar prioridades de
#      memoria, retencion y enrutamiento en instancias ligeras.
#   3. Persistir clasificaciones y perfiles de dominio en SQLite
#      (`clasificaciones_etapa8` y `estadisticas_dominios_etapa8`) con
#      contadores de frecuencia y promedio de confianza.
#   4. Exponer rutas HTTP `/etapa-8`, `/etapa-8/clasificar`,
#      `/etapa-8/dominios` y `/etapa-8/lote` integradas con el log,
#      auditoria y bases de etapas previas.
# ==============================================================================

ETAPA_OCTAVA: int = 8
BLOQUE_SEGUNDO: int = 2
DB_FILE_ETAPA_8: Path = DATA_DIR / "c_pro_fractal_etapa8.sqlite3"

MAX_CLASIFICACIONES_CONSULTA: int = 200
DEFAULT_CLASIFICACIONES_CONSULTA: int = 25
MAX_LOTE_CLASIFICACION: int = 50
MAX_HISTORIAL_ETAPA_8: int = 100

DOMINIO_CODIGO: str = "codigo_y_sistemas"
DOMINIO_DATOS: str = "datos_y_metricas"
DOMINIO_GEOLOGIA_ENERGIA: str = "geologia_y_energia"
DOMINIO_TEXTO_OPERATIVO: str = "texto_operativo"
DOMINIO_GENERAL: str = "consulta_general"

_LOCK_DB_ETAPA_8 = threading.RLock()
_VENTANA_CLASIFICACIONES_ETAPA_8: deque = deque(maxlen=MAX_HISTORIAL_ETAPA_8)

_PALABRAS_DOMINIO: Dict[str, List[str]] = {
    DOMINIO_CODIGO: [
        "def ",
        "class ",
        "import ",
        "return ",
        "flask",
        "sqlite",
        "json",
        "api",
        "endpoint",
        "script",
        "error",
        "exception",
        "python",
        "html",
        "http",
        "route",
        "token",
        "hash",
    ],
    DOMINIO_DATOS: [
        "promedio",
        "porcentaje",
        "metrica",
        "metricas",
        "estadistica",
        "tabla",
        "columna",
        "fila",
        "total",
        "maximo",
        "minimo",
        "lote",
        "chunk",
        "ahorro",
        "costo",
        "frecuencia",
    ],
    DOMINIO_GEOLOGIA_ENERGIA: [
        "petroleo",
        "crudo",
        "gas",
        "hidrocarburo",
        "hidrocarburos",
        "cuenca",
        "sedimentaria",
        "yacimiento",
        "trampa",
        "api",
        "refinacion",
        "upstream",
        "midstream",
        "downstream",
        "geologia",
        "barril",
        "pozo",
    ],
    DOMINIO_TEXTO_OPERATIVO: [
        "paso",
        "etapa",
        "bloque",
        "proceso",
        "procedimiento",
        "instruccion",
        "instrucciones",
        "verificar",
        "validar",
        "guardar",
        "respaldo",
        "auditoria",
        "estado",
        "configuracion",
    ],
}

_PATRONES_TECNICOS_CODIGO = re.compile(
    r"(\{\{[A-Z0-9_]+\}\}|`[^`]+`|->|==|!=|<=|>=|\bdef\s+\w+|\bSELECT\b|\bCREATE\s+TABLE\b)",
    re.IGNORECASE,
)


@dataclass
class PuntuacionDominio:
    dominio: str
    puntaje: float
    coincidencias: List[str]


@dataclass
class ResultadoClasificacionEtapa8:
    dominio_principal: str
    dominio_secundario: str
    confianza: float
    es_mixto: bool
    huella_canonica: str
    huella_esqueleto: str
    puntuaciones: List[Dict[str, Any]]
    perfil_retencion: Dict[str, Any]
    clasificacion_id: int = 0
    persistido_en: str = ""
    clasificado_utc: str = ""


@dataclass
class RegistroClasificacionSQLite:
    id: int
    dominio_principal: str
    dominio_secundario: str
    confianza: float
    es_mixto: int
    origen: str
    etiqueta: str
    huella_canonica: str
    huella_esqueleto: str
    longitud_chars: int
    registrado_utc: str


# ==============================================================================
# MOTOR HEURISTICO LIGERO DE CLASIFICACION POR DOMINIO
# ==============================================================================

def _perfil_retencion_por_dominio(dominio: str, puntaje_complejidad: float = 10.0) -> Dict[str, Any]:
    """Define parametros sugeridos de cache/retencion segun el dominio detectado."""
    if dominio == DOMINIO_CODIGO:
        ttl_sugerido = 7200
        prioridad_cache = "alta"
        conservar_esqueleto = True
    elif dominio == DOMINIO_GEOLOGIA_ENERGIA:
        ttl_sugerido = 5400
        prioridad_cache = "alta"
        conservar_esqueleto = True
    elif dominio == DOMINIO_DATOS:
        ttl_sugerido = 3600
        prioridad_cache = "media_alta"
        conservar_esqueleto = True
    elif dominio == DOMINIO_TEXTO_OPERATIVO:
        ttl_sugerido = 3600
        prioridad_cache = "media"
        conservar_esqueleto = True
    else:
        ttl_sugerido = 1800
        prioridad_cache = "estandar"
        conservar_esqueleto = False

    if puntaje_complejidad >= 70.0:
        ttl_sugerido = int(ttl_sugerido * 1.25)

    return {
        "dominio": dominio,
        "ttl_cache_sugerido_seg": ttl_sugerido,
        "prioridad_cache": prioridad_cache,
        "conservar_esqueleto_fractal": conservar_esqueleto,
    }


def clasificar_texto_en_dominios_etapa_8(texto_crudo: Any) -> Dict[str, Any]:
    """Evalua afinidad con dominios predefinidos de forma determinista y rapida."""
    norm = analizar_y_normalizar_texto(texto_crudo)
    ext = extraer_esqueleto_y_variables(norm.texto_limpio)
    texto_busqueda = f"{norm.texto_canonico}\n{norm.texto_limpio.lower()}"

    puntuaciones_obj: List[PuntuacionDominio] = []

    for dominio, terminos in _PALABRAS_DOMINIO.items():
        hallados: List[str] = []
        puntos = 0.0
        for term in terminos:
            term_norm = term.lower()
            if term_norm in texto_busqueda:
                hallados.append(term)
                puntos += 1.5 if len(term_norm) >= 6 else 1.0

        if dominio == DOMINIO_CODIGO:
            matches_cod = _PATRONES_TECNICOS_CODIGO.findall(norm.texto_limpio)
            if matches_cod:
                puntos += min(4.0, len(matches_cod) * 0.8)
                hallados.append(f"patron_tecnico({len(matches_cod)})")

        puntuaciones_obj.append(
            PuntuacionDominio(
                dominio=dominio,
                puntaje=round(puntos, 2),
                coincidencias=hallados[:10],
            )
        )

    puntuaciones_obj.sort(key=lambda item: (-item.puntaje, item.dominio))

    mejor = puntuaciones_obj[0]
    segundo = puntuaciones_obj[1] if len(puntuaciones_obj) > 1 else PuntuacionDominio(
        dominio=DOMINIO_GENERAL, puntaje=0.0, coincidencias=[]
    )

    if mejor.puntaje <= 0.0:
        dominio_principal = DOMINIO_GENERAL
        dominio_secundario = DOMINIO_TEXTO_OPERATIVO
        confianza = 0.65
        es_mixto = False
    else:
        dominio_principal = mejor.dominio
        dominio_secundario = segundo.dominio if segundo.puntaje > 0 else DOMINIO_GENERAL
        total_puntos = sum(max(0.0, p.puntaje) for p in puntuaciones_obj)
        proporcion = (mejor.puntaje / total_puntos) if total_puntos > 0 else 0.5
        confianza = round(min(0.99, max(0.55, 0.55 + (proporcion * 0.44))), 2)
        es_mixto = bool(segundo.puntaje > 0 and (segundo.puntaje / mejor.puntaje) >= 0.65)

    evaluacion_esf = evaluar_esfuerzo_entrada(norm.texto_limpio, extraccion=ext)
    perfil = _perfil_retencion_por_dominio(
        dominio_principal,
        puntaje_complejidad=evaluacion_esf.puntaje_complejidad,
    )

    return {
        "dominio_principal": dominio_principal,
        "dominio_secundario": dominio_secundario,
        "confianza": confianza,
        "es_mixto": es_mixto,
        "longitud_chars": norm.longitud_original,
        "huella_canonica": norm.huella_canonica,
        "huella_esqueleto": ext.huella_esqueleto,
        "puntuaciones": [asdict(p) for p in puntuaciones_obj],
        "perfil_retencion": perfil,
    }


# ==============================================================================
# PERSISTENCIA Y CONSULTA DE DOMINIOS EN SQLITE (ETAPA 8)
# ==============================================================================

def _abrir_conexion_sqlite_etapa8() -> sqlite3.Connection:
    """Abre conexion SQLite dedicada a clasificaciones de dominio en modo WAL."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(DB_FILE_ETAPA_8),
        timeout=DB_TIMEOUT_SEGUNDOS,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _crear_esquema_sqlite_etapa8(conn: sqlite3.Connection) -> None:
    """Crea tablas e indices de clasificaciones y dominios para la Etapa 8."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS clasificaciones_etapa8 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            dominio_principal TEXT NOT NULL,
            dominio_secundario TEXT NOT NULL,
            confianza REAL NOT NULL DEFAULT 0.5,
            es_mixto INTEGER NOT NULL DEFAULT 0,
            origen TEXT NOT NULL DEFAULT 'general',
            etiqueta TEXT NOT NULL DEFAULT 'clasificacion_etapa8',
            huella_canonica TEXT NOT NULL DEFAULT '',
            huella_esqueleto TEXT NOT NULL DEFAULT '',
            longitud_chars INTEGER NOT NULL DEFAULT 0,
            detalle_json TEXT NOT NULL,
            registrado_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS estadisticas_dominios_etapa8 (
            dominio TEXT PRIMARY KEY,
            total_entradas INTEGER NOT NULL DEFAULT 0,
            total_mixtas INTEGER NOT NULL DEFAULT 0,
            suma_confianza REAL NOT NULL DEFAULT 0.0,
            ultimo_registro_utc TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_clasif8_dominio
        ON clasificaciones_etapa8 (dominio_principal, id DESC);
        """
    )
    conn.commit()


def inicializar_base_etapa_8() -> Dict[str, Any]:
    """Inicializa la base SQLite de la Etapa 8 y devuelve su estado."""
    with _LOCK_DB_ETAPA_8:
        conn = _abrir_conexion_sqlite_etapa8()
        try:
            _crear_esquema_sqlite_etapa8(conn)
            version_sqlite = conn.execute("SELECT sqlite_version();").fetchone()[0]
            modo_journal = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            total_clasif = conn.execute(
                "SELECT COUNT(*) FROM clasificaciones_etapa8;"
            ).fetchone()[0]
            filas_dom = conn.execute(
                """
                SELECT dominio, total_entradas, total_mixtas, suma_confianza, ultimo_registro_utc
                FROM estadisticas_dominios_etapa8
                ORDER BY total_entradas DESC, dominio ASC;
                """
            ).fetchall()
        finally:
            conn.close()

    resumen_dominios = []
    for f in filas_dom:
        tot = int(f["total_entradas"])
        prom_conf = round(float(f["suma_confianza"]) / tot, 2) if tot > 0 else 0.0
        resumen_dominios.append(
            {
                "dominio": str(f["dominio"]),
                "total_entradas": tot,
                "total_mixtas": int(f["total_mixtas"]),
                "promedio_confianza": prom_conf,
                "ultimo_registro_utc": str(f["ultimo_registro_utc"]),
            }
        )

    info = {
        "etapa": ETAPA_OCTAVA,
        "bloque_actual": BLOQUE_SEGUNDO,
        "archivo_db": str(DB_FILE_ETAPA_8),
        "existe_db": DB_FILE_ETAPA_8.exists(),
        "tamano_bytes": DB_FILE_ETAPA_8.stat().st_size if DB_FILE_ETAPA_8.exists() else 0,
        "sqlite_version": version_sqlite,
        "journal_mode": modo_journal,
        "total_clasificaciones_registradas": int(total_clasif),
        "dominios": resumen_dominios,
        "inicializado_utc": obtener_timestamp_utc(),
    }

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_OCTAVA} (Bloque {BLOQUE_SEGUNDO}) dominios-SQLite lista "
            f"(clasificaciones={info['total_clasificaciones_registradas']})."
        ),
        nivel="INFO",
        categoria="DOMINIOS_ETAPA8",
        metadatos=info,
    )
    return info


def registrar_clasificacion_etapa_8(
    texto_crudo: Any,
    origen: str = "general",
    etiqueta: str = "clasificacion_etapa8",
) -> ResultadoClasificacionEtapa8:
    """Clasifica un texto en dominios y persiste el evento y contadores en SQLite."""
    analisis = clasificar_texto_en_dominios_etapa_8(texto_crudo)
    origen_limpio = (str(origen or "general").strip() or "general")[:64]
    etiqueta_limpia = (str(etiqueta or "clasificacion_etapa8").strip() or "clasificacion_etapa8")[:64]
    ahora_utc = obtener_timestamp_utc()

    dom_prin = str(analisis["dominio_principal"])
    dom_sec = str(analisis["dominio_secundario"])
    conf = float(analisis["confianza"])
    mixto_int = 1 if analisis["es_mixto"] else 0
    long_chars = int(analisis["longitud_chars"])

    with _LOCK_DB_ETAPA_8:
        conn = _abrir_conexion_sqlite_etapa8()
        try:
            _crear_esquema_sqlite_etapa8(conn)
            cur = conn.execute(
                """
                INSERT INTO clasificaciones_etapa8 (
                    dominio_principal,
                    dominio_secundario,
                    confianza,
                    es_mixto,
                    origen,
                    etiqueta,
                    huella_canonica,
                    huella_esqueleto,
                    longitud_chars,
                    detalle_json,
                    registrado_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    dom_prin,
                    dom_sec,
                    conf,
                    mixto_int,
                    origen_limpio,
                    etiqueta_limpia,
                    str(analisis["huella_canonica"]),
                    str(analisis["huella_esqueleto"]),
                    long_chars,
                    json.dumps(analisis, ensure_ascii=False),
                    ahora_utc,
                ),
            )
            clasif_id = int(cur.lastrowid)

            conn.execute(
                """
                INSERT INTO estadisticas_dominios_etapa8 (
                    dominio, total_entradas, total_mixtas, suma_confianza, ultimo_registro_utc
                ) VALUES (?, 1, ?, ?, ?)
                ON CONFLICT(dominio) DO UPDATE SET
                    total_entradas = total_entradas + 1,
                    total_mixtas = total_mixtas + excluded.total_mixtas,
                    suma_confianza = suma_confianza + excluded.suma_confianza,
                    ultimo_registro_utc = excluded.ultimo_registro_utc;
                """,
                (dom_prin, mixto_int, conf, ahora_utc),
            )
            conn.commit()
        finally:
            conn.close()

    resultado = ResultadoClasificacionEtapa8(
        dominio_principal=dom_prin,
        dominio_secundario=dom_sec,
        confianza=conf,
        es_mixto=bool(analisis["es_mixto"]),
        huella_canonica=str(analisis["huella_canonica"]),
        huella_esqueleto=str(analisis["huella_esqueleto"]),
        puntuaciones=list(analisis["puntuaciones"]),
        perfil_retencion=dict(analisis["perfil_retencion"]),
        clasificacion_id=clasif_id,
        persistido_en=str(DB_FILE_ETAPA_8),
        clasificado_utc=ahora_utc,
    )

    _VENTANA_CLASIFICACIONES_ETAPA_8.append(
        {
            "clasificacion_id": clasif_id,
            "dominio_principal": dom_prin,
            "confianza": conf,
            "es_mixto": bool(analisis["es_mixto"]),
            "registrado_utc": ahora_utc,
        }
    )

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_OCTAVA} clasificacion_id={clasif_id} "
            f"dominio='{dom_prin}' confianza={conf}"
        ),
        nivel="INFO",
        categoria="CLASIFICACION_ETAPA8",
        metadatos={
            "clasificacion_id": clasif_id,
            "dominio_principal": dom_prin,
            "confianza": conf,
        },
    )
    return resultado


def listar_clasificaciones_etapa_8(
    limite: int = DEFAULT_CLASIFICACIONES_CONSULTA,
    dominio_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Lista clasificaciones recientes y el resumen acumulado por dominio."""
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_CLASIFICACIONES_CONSULTA,
        minimo=1,
        maximo=MAX_CLASIFICACIONES_CONSULTA,
    )
    dom_limpio = str(dominio_filtro).strip().lower() if dominio_filtro else ""

    with _LOCK_DB_ETAPA_8:
        conn = _abrir_conexion_sqlite_etapa8()
        try:
            _crear_esquema_sqlite_etapa8(conn)
            if dom_limpio:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM clasificaciones_etapa8
                    WHERE dominio_principal = ?
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (dom_limpio, limite_seguro),
                ).fetchall()
            else:
                filas = conn.execute(
                    """
                    SELECT *
                    FROM clasificaciones_etapa8
                    ORDER BY id DESC
                    LIMIT ?;
                    """,
                    (limite_seguro,),
                ).fetchall()

            filas_dom = conn.execute(
                """
                SELECT dominio, total_entradas, total_mixtas, suma_confianza, ultimo_registro_utc
                FROM estadisticas_dominios_etapa8
                ORDER BY total_entradas DESC, dominio ASC;
                """
            ).fetchall()
        finally:
            conn.close()

    registros = [
        asdict(
            RegistroClasificacionSQLite(
                id=int(f["id"]),
                dominio_principal=str(f["dominio_principal"]),
                dominio_secundario=str(f["dominio_secundario"]),
                confianza=float(f["confianza"]),
                es_mixto=int(f["es_mixto"]),
                origen=str(f["origen"]),
                etiqueta=str(f["etiqueta"]),
                huella_canonica=str(f["huella_canonica"]),
                huella_esqueleto=str(f["huella_esqueleto"]),
                longitud_chars=int(f["longitud_chars"]),
                registrado_utc=str(f["registrado_utc"]),
            )
        )
        for f in filas
    ]

    dominios_agg = []
    for fd in filas_dom:
        tot = int(fd["total_entradas"])
        dominios_agg.append(
            {
                "dominio": str(fd["dominio"]),
                "total_entradas": tot,
                "total_mixtas": int(fd["total_mixtas"]),
                "promedio_confianza": round(float(fd["suma_confianza"]) / tot, 2) if tot > 0 else 0.0,
                "ultimo_registro_utc": str(fd["ultimo_registro_utc"]),
            }
        )

    return {
        "etapa": ETAPA_OCTAVA,
        "bloque_actual": BLOQUE_SEGUNDO,
        "archivo_db": str(DB_FILE_ETAPA_8),
        "filtro_dominio": dom_limpio or None,
        "limite_solicitado": limite_seguro,
        "estadisticas_por_dominio": dominios_agg,
        "clasificaciones_devueltas": len(registros),
        "clasificaciones": registros,
    }


ESTADO_ETAPA_8: Dict[str, Any] = inicializar_base_etapa_8()


# ==============================================================================
# RUTAS HTTP DE LA ETAPA 8
# ==============================================================================

@app.route("/etapa-8", methods=["GET"])
def ruta_etapa_8():
    """Devuelve estado y estadisticas de dominios del inicio del Bloque 2."""
    info = inicializar_base_etapa_8()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_OCTAVA,
            "bloque": BLOQUE_SEGUNDO,
            "dominios_soportados": [
                DOMINIO_CODIGO,
                DOMINIO_DATOS,
                DOMINIO_GEOLOGIA_ENERGIA,
                DOMINIO_TEXTO_OPERATIVO,
                DOMINIO_GENERAL,
            ],
            "estado_base": info,
            "ventana_reciente": list(_VENTANA_CLASIFICACIONES_ETAPA_8)[-15:],
            "rutas_etapa_8": [
                "/etapa-8",
                "/etapa-8/clasificar",
                "/etapa-8/dominios",
                "/etapa-8/lote",
            ],
        }
    )


@app.route("/etapa-8/clasificar", methods=["POST", "GET"])
def ruta_clasificar_etapa_8():
    """Clasifica un texto en dominios y guarda el resultado en SQLite."""
    texto = ""
    origen = "api"
    etiqueta = "clasificacion_etapa8"

    if request.method == "POST":
        datos = request.get_json(silent=True)
        if isinstance(datos, dict):
            texto = datos.get("texto", "")
            origen = str(datos.get("origen", "api"))
            etiqueta = str(datos.get("etiqueta", "clasificacion_etapa8"))
        elif request.form and "texto" in request.form:
            texto = request.form.get("texto", "")
            origen = str(request.form.get("origen", "form"))
        elif request.data:
            texto = request.data.decode("utf-8", errors="replace")
    else:
        texto = request.args.get("texto", "")
        origen = str(request.args.get("origen", "query"))
        etiqueta = str(request.args.get("etiqueta", "clasificacion_etapa8"))

    if not str(texto or "").strip():
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_OCTAVA,
                "mensaje": "Debes enviar un campo 'texto' no vacio para clasificar.",
            },
            codigo_http=400,
        )

    res = registrar_clasificacion_etapa_8(
        texto_crudo=texto,
        origen=origen,
        etiqueta=etiqueta,
    )
    escribir_auditoria(
        accion="CLASIFICACION_DOMINIO_ETAPA8",
        detalle=(
            f"Clasificacion_id={res.clasificacion_id}, "
            f"dominio={res.dominio_principal}, confianza={res.confianza}"
        ),
        metadatos={
            "clasificacion_id": res.clasificacion_id,
            "dominio_principal": res.dominio_principal,
        },
    )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_OCTAVA,
            "bloque": BLOQUE_SEGUNDO,
            "clasificacion": asdict(res),
        }
    )


@app.route("/etapa-8/dominios", methods=["GET"])
def ruta_dominios_etapa_8():
    """Lista las clasificaciones registradas y los contadores por dominio."""
    limite = request.args.get("limite", str(DEFAULT_CLASIFICACIONES_CONSULTA))
    dominio = request.args.get("dominio")
    consulta = listar_clasificaciones_etapa_8(limite=limite, dominio_filtro=dominio)
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_OCTAVA,
            "consulta": consulta,
        }
    )


@app.route("/etapa-8/lote", methods=["POST"])
def ruta_lote_clasificacion_etapa_8():
    """Clasifica una lista de textos en lote y devuelve la distribucion."""
    datos = request.get_json(silent=True)
    if not isinstance(datos, dict) or not isinstance(datos.get("textos"), list):
        return _responder_json(
            {
                "estado": "error",
                "codigo": 400,
                "etapa": ETAPA_OCTAVA,
                "mensaje": "Debes enviar un JSON con la clave 'textos' como lista.",
            },
            codigo_http=400,
        )

    textos_raw = datos.get("textos", [])[:MAX_LOTE_CLASIFICACION]
    origen = str(datos.get("origen", "lote_dominios"))
    etiqueta = str(datos.get("etiqueta", "lote_clasificacion_etapa8"))

    resultados: List[Dict[str, Any]] = []
    conteo_dom: Dict[str, int] = {}

    for item in textos_raw:
        if not str(item or "").strip():
            continue
        res_item = registrar_clasificacion_etapa_8(
            texto_crudo=item,
            origen=origen,
            etiqueta=etiqueta,
        )
        resultados.append(asdict(res_item))
        conteo_dom[res_item.dominio_principal] = (
            conteo_dom.get(res_item.dominio_principal, 0) + 1
        )

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_OCTAVA,
            "bloque": BLOQUE_SEGUNDO,
            "total_procesados": len(resultados),
            "distribucion_dominios": conteo_dom,
            "resultados": resultados,
        }
    )
# ==============================================================================
# PARTE 9: MOTOR FRACTAL PROCEDURAL PARA MURPHY-CORE SUPAPLEX RETRO
# Insertar encima de `if __name__ == "__main__":` en app.py
# ==============================================================================

import math
import json
from flask import Response, jsonify, request

PARTE_NOVENA: int = 9
MOTOR_FRACTAL_NOMBRE: str = "MC-FRACTAL-ENGINE-V9"

FRACTAL_PALETAS = {
    "clasico": {
        "nombre": "Supaplex Clásico CRT",
        "fondo": "#070b14",
        "panel": "#101827",
        "borde": "#26354d",
        "acento": "#38bdf8",
        "murphy": "#facc15",
        "infotron": "#38bdf8",
        "zonk": "#94a3b8",
        "base": "#475569",
        "pared": "#e11d48",
        "salida": "#22c55e",
        "tijera": "#f97316",
        "port": "#a855f7",
        "texto": "#f8fafc",
    },
    "nebulosa": {
        "nombre": "Nebulosa Fractálica",
        "fondo": "#090514",
        "panel": "#150d29",
        "borde": "#3b236e",
        "acento": "#c084fc",
        "murphy": "#fde047",
        "infotron": "#22d3ee",
        "zonk": "#cbd5e1",
        "base": "#4c1d95",
        "pared": "#fb7185",
        "salida": "#4ade80",
        "tijera": "#fb923c",
        "port": "#e879f9",
        "texto": "#f5f3ff",
    },
    "amara": {
        "nombre": "Cobre & Circuito",
        "fondo": "#0c0a07",
        "panel": "#1c1610",
        "borde": "#4a3723",
        "acento": "#f59e0b",
        "murphy": "#fef08a",
        "infotron": "#38bdf8",
        "zonk": "#a8a29e",
        "base": "#574128",
        "pared": "#ef4444",
        "salida": "#10b981",
        "tijera": "#f97316",
        "port": "#ec4899",
        "texto": "#fafaf9",
    },
}

FRACTAL_PRESETS = {
    "mandelbrot_laberinto": {
        "titulo": "Laberinto Mandelbrot",
        "modo": "mandelbrot",
        "semilla": 101,
        "iteraciones": 36,
        "escala": 2.75,
        "centro_x": -0.52,
        "centro_y": 0.0,
        "densidad_zonks": 0.16,
        "densidad_infotrones": 0.18,
        "densidad_tijeras": 0.04,
        "simetria": "espejo_x",
        "suavizado": True,
    },
    "julia_nucleo": {
        "titulo": "Núcleo Julia Cuántico",
        "modo": "julia",
        "semilla": 202,
        "iteraciones": 40,
        "escala": 3.1,
        "centro_x": 0.0,
        "centro_y": 0.0,
        "julia_cr": -0.7269,
        "julia_ci": 0.1889,
        "densidad_zonks": 0.18,
        "densidad_infotrones": 0.20,
        "densidad_tijeras": 0.05,
        "simetria": "cuadrante",
        "suavizado": True,
    },
    "sierpinski_fortaleza": {
        "titulo": "Fortaleza Sierpinski",
        "modo": "sierpinski",
        "semilla": 303,
        "iteraciones": 32,
        "escala": 2.5,
        "centro_x": 0.0,
        "centro_y": 0.0,
        "densidad_zonks": 0.14,
        "densidad_infotrones": 0.22,
        "densidad_tijeras": 0.04,
        "simetria": "ninguna",
        "suavizado": False,
    },
    "ondas_armonicas": {
        "titulo": "Ondas Armónicas Retro",
        "modo": "armonico",
        "semilla": 404,
        "iteraciones": 28,
        "escala": 3.4,
        "centro_x": 0.15,
        "centro_y": -0.1,
        "densidad_zonks": 0.17,
        "densidad_infotrones": 0.19,
        "densidad_tijeras": 0.06,
        "simetria": "espejo_y",
        "suavizado": True,
    },
}


def _hash_coordenada(x: int, y: int, semilla: int) -> float:
    n = (x * 374761393 + y * 668265263 + semilla * 1442695041) & 0xFFFFFFFF
    n = (n ^ (n >> 13)) * 1274126177 & 0xFFFFFFFF
    n = n ^ (n >> 16)
    return (n & 0xFFFFFF) / float(0xFFFFFF)


def _valor_fractal_celda(
    col: int,
    fila: int,
    ancho: int,
    alto: int,
    modo: str,
    semilla: int,
    iteraciones: int,
    escala: float,
    centro_x: float,
    centro_y: float,
    julia_cr: float,
    julia_ci: float,
    suavizado: bool,
) -> float:
    nx = ((col / max(1, ancho - 1)) - 0.5) * escala + centro_x
    ny = ((fila / max(1, alto - 1)) - 0.5) * escala + centro_y

    if modo == "sierpinski":
        sx = abs(col + (semilla % 17))
        sy = abs(fila + (semilla % 29))
        and_val = (sx & sy) % max(2, (iteraciones % 11) + 2)
        base = 1.0 - (and_val / max(1.0, float((iteraciones % 11) + 2)))
        ruido = _hash_coordenada(col, fila, semilla) * 0.12
        return max(0.0, min(1.0, base * 0.88 + ruido))

    if modo == "armonico":
        frec = 1.6 + (semilla % 7) * 0.35
        onda1 = math.sin(nx * frec * math.pi + semilla * 0.1)
        onda2 = math.cos(ny * frec * math.pi - semilla * 0.13)
        ondas3 = math.sin((nx * nx + ny * ny) * (1.5 + (iteraciones % 9) * 0.25) * math.pi)
        val = (onda1 * 0.4 + onda2 * 0.4 + ondas3 * 0.2 + 1.0) * 0.5
        ruido = _hash_coordenada(col, fila, semilla) * 0.08
        return max(0.0, min(1.0, val * 0.92 + ruido))

    if modo == "julia":
        zr, zi = nx, ny
        cr, ci = julia_cr, julia_ci
    else:
        zr, zi = 0.0, 0.0
        cr, ci = nx, ny

    max_iter = max(8, min(120, iteraciones))
    escapo = max_iter
    mag2 = 0.0

    for i in range(max_iter):
        zr2 = zr * zr
        zi2 = zi * zi
        mag2 = zr2 + zi2
        if mag2 > 4.0:
            escapo = i
            break
        nuevo_zr = zr2 - zi2 + cr
        zi = 2.0 * zr * zi + ci
        zr = nuevo_zr

    if escapo >= max_iter:
        return 0.0

    if suavizado and mag2 > 1.0:
        log_zn = math.log(mag2) * 0.5
        nu = math.log(max(1e-9, log_zn / math.log(2.0))) / math.log(2.0)
        suave = max(0.0, min(float(max_iter), escapo + 1.0 - nu))
        return max(0.0, min(1.0, suave / float(max_iter)))

    return max(0.0, min(1.0, escapo / float(max_iter)))


def _aplicar_simetria(col: int, fila: int, ancho: int, alto: int, simetria: str):
    if simetria == "espejo_x":
        c = col if col < ancho // 2 else (ancho - 1 - col)
        return c, fila
    if simetria == "espejo_y":
        f = fila if fila < alto // 2 else (alto - 1 - fila)
        return col, f
    if simetria == "cuadrante":
        c = col if col < ancho // 2 else (ancho - 1 - col)
        f = fila if fila < alto // 2 else (alto - 1 - fila)
        return c, f
    return col, fila


def generar_mapa_fractal(
    ancho: int = 32,
    alto: int = 20,
    modo: str = "mandelbrot",
    semilla: int = 101,
    iteraciones: int = 36,
    escala: float = 2.75,
    centro_x: float = -0.52,
    centro_y: float = 0.0,
    julia_cr: float = -0.7269,
    julia_ci: float = 0.1889,
    densidad_zonks: float = 0.16,
    densidad_infotrones: float = 0.18,
    densidad_tijeras: float = 0.04,
    simetria: str = "espejo_x",
    suavizado: bool = True,
) -> dict:
    """
    Genera una matriz de celdas compatible con Supaplex usando un motor fractal:
      0 = vacío
      1 = base / tierra
      2 = zonk (piedra / esfera metálica)
      3 = infotron (recolectable)
      4 = pared / borde metálico
      5 = salida (exit)
      6 = tijera / enemigo
      7 = puerto / energía
      8 = murphy (jugador)
    """
    ancho = max(16, min(64, int(ancho)))
    alto = max(12, min(40, int(alto)))
    modo_valido = modo if modo in ("mandelbrot", "julia", "sierpinski", "armonico") else "mandelbrot"

    grid = [[1 for _ in range(ancho)] for _ in range(alto)]
    campo_fractal = [[0.0 for _ in range(ancho)] for _ in range(alto)]

    for fila in range(alto):
        for col in range(ancho):
            if fila == 0 or fila == alto - 1 or col == 0 or col == ancho - 1:
                grid[fila][col] = 4
                continue

            sc, sf = _aplicar_simetria(col, fila, ancho, alto, simetria)
            val = _valor_fractal_celda(
                col=sc,
                fila=sf,
                ancho=ancho,
                alto=alto,
                modo=modo_valido,
                semilla=semilla,
                iteraciones=iteraciones,
                escala=escala,
                centro_x=centro_x,
                centro_y=centro_y,
                julia_cr=julia_cr,
                julia_ci=julia_ci,
                suavizado=suavizado,
            )
            campo_fractal[fila][col] = round(val, 4)
            rnd = _hash_coordenada(col, fila, semilla + 7919)

            if val >= 0.78:
                grid[fila][col] = 4 if rnd < 0.72 else 7
            elif val >= 0.56:
                if rnd < densidad_zonks:
                    grid[fila][col] = 2
                elif rnd < densidad_zonks + densidad_infotrones:
                    grid[fila][col] = 3
                else:
                    grid[fila][col] = 1
            elif val >= 0.30:
                if rnd < densidad_infotrones * 1.15:
                    grid[fila][col] = 3
                elif rnd < densidad_infotrones * 1.15 + densidad_tijeras:
                    grid[fila][col] = 6
                elif rnd < 0.45:
                    grid[fila][col] = 0
                else:
                    grid[fila][col] = 1
            else:
                if rnd < 0.52:
                    grid[fila][col] = 0
                elif rnd < 0.52 + densidad_zonks * 0.85:
                    grid[fila][col] = 2
                else:
                    grid[fila][col] = 1

    inicio_x, inicio_y = 2, 2
    salida_x, salida_y = ancho - 3, alto - 3

    for dy in range(-1, 2):
        for dx in range(-1, 2):
            yy, xx = inicio_y + dy, inicio_x + dx
            if 1 <= yy < alto - 1 and 1 <= xx < ancho - 1:
                grid[yy][xx] = 0

    for dy in range(-1, 2):
        for dx in range(-1, 2):
            yy, xx = salida_y + dy, salida_x + dx
            if 1 <= yy < alto - 1 and 1 <= xx < ancho - 1:
                grid[yy][xx] = 0

    # Garantizar corredor despejado entre inicio y salida
    cx, cy = inicio_x, inicio_y
    while cx != salida_x:
        if 1 <= cy < alto - 1 and 1 <= cx < ancho - 1:
            grid[cy][cx] = 0
            if cy - 1 >= 1 and grid[cy - 1][cx] == 2:
                grid[cy - 1][cx] = 1
        cx += 1 if cx < salida_x else -1

    while cy != salida_y:
        if 1 <= cy < alto - 1 and 1 <= salida_x < ancho - 1:
            grid[cy][salida_x] = 0
        cy += 1 if cy < salida_y else -1

    # Asegurar al menos 6 infotrones distribuidos
    infotrones_pos = []
    for f in range(1, alto - 1):
        for c in range(1, ancho - 1):
            if grid[f][c] == 3:
                infotrones_pos.append((c, f))

    if len(infotrones_pos) < 6:
        for f in range(2, alto - 2, 2):
            for c in range(2, ancho - 2, 3):
                if (c, f) not in ((inicio_x, inicio_y), (salida_x, salida_y)) and grid[f][c] in (0, 1):
                    grid[f][c] = 3
                    infotrones_pos.append((c, f))
                    if len(infotrones_pos) >= 8:
                        break
            if len(infotrones_pos) >= 8:
                break

    grid[inicio_y][inicio_x] = 8
    grid[salida_y][salida_x] = 5

    conteos = {
        "vacio": sum(row.count(0) for row in grid),
        "base": sum(row.count(1) for row in grid),
        "zonk": sum(row.count(2) for row in grid),
        "infotron": sum(row.count(3) for row in grid),
        "pared": sum(row.count(4) for row in grid),
        "salida": sum(row.count(5) for row in grid),
        "tijera": sum(row.count(6) for row in grid),
        "port": sum(row.count(7) for row in grid),
        "murphy": sum(row.count(8) for row in grid),
    }

    return {
        "motor": MOTOR_FRACTAL_NOMBRE,
        "parte": PARTE_NOVENA,
        "ancho": ancho,
        "alto": alto,
        "modo": modo_valido,
        "semilla": int(semilla),
        "iteraciones": int(iteraciones),
        "escala": float(escala),
        "centro_x": float(centro_x),
        "centro_y": float(centro_y),
        "julia_cr": float(julia_cr),
        "julia_ci": float(julia_ci),
        "simetria": simetria,
        "suavizado": bool(suavizado),
        "inicio": {"x": inicio_x, "y": inicio_y},
        "salida": {"x": salida_x, "y": salida_y},
        "infotrones_totales": conteos["infotron"],
        "conteos": conteos,
        "grid": grid,
        "campo_fractal": campo_fractal,
    }


HTML_MOTOR_FRACTAL = r"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />
<title>Parte 9 — Motor Fractal | Murphy-Core Supaplex Retro</title>
<style>
  :root {
    --bg: #070b14;
    --panel: #101827;
    --borde: #26354d;
    --acento: #38bdf8;
    --texto: #f8fafc;
    --muted: #94a3b8;
  }
  * { box-sizing: border-box; user-select: none; -webkit-tap-highlight-color: transparent; }
  html, body {
    margin: 0;
    padding: 0;
    background: var(--bg);
    color: var(--texto);
    font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
    min-height: 100vh;
  }
  .topbar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 10px 14px;
    background: var(--panel);
    border-bottom: 1px solid var(--borde);
    position: sticky;
    top: 0;
    z-index: 20;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 8px;
    font-weight: 700;
    font-size: 14px;
  }
  .badge {
    background: rgba(56, 189, 248, 0.16);
    color: var(--acento);
    border: 1px solid rgba(56, 189, 248, 0.4);
    padding: 2px 8px;
    border-radius: 999px;
    font-size: 11px;
  }
  .stats {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    font-size: 12px;
  }
  .stat-pill {
    background: rgba(255,255,255,0.04);
    border: 1px solid var(--borde);
    padding: 4px 10px;
    border-radius: 8px;
  }
  .layout {
    display: grid;
    grid-template-columns: minmax(0, 1fr) 310px;
    gap: 12px;
    padding: 12px;
    max-width: 1440px;
    margin: 0 auto;
  }
  @media (max-width: 960px) {
    .layout { grid-template-columns: 1fr; }
  }
  .stage-box {
    background: var(--panel);
    border: 1px solid var(--borde);
    border-radius: 12px;
    padding: 10px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .canvas-wrap {
    position: relative;
    width: 100%;
    aspect-ratio: 16 / 10;
    background: #04070d;
    border: 1px solid var(--borde);
    border-radius: 8px;
    overflow: hidden;
  }
  canvas {
    width: 100%;
    height: 100%;
    display: block;
    image-rendering: pixelated;
  }
  .controls-bar {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    align-items: center;
    justify-content: space-between;
  }
  .btn-group {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
  button, select, input[type="number"] {
    background: #0b1220;
    color: var(--texto);
    border: 1px solid var(--borde);
    border-radius: 8px;
    padding: 7px 10px;
    font-size: 12px;
    cursor: pointer;
  }
  button:hover { border-color: var(--acento); }
  button.primario {
    background: var(--acento);
    color: #04101c;
    font-weight: 700;
    border-color: var(--acento);
  }
  .sidebar {
    background: var(--panel);
    border: 1px solid var(--borde);
    border-radius: 12px;
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .ctrl-row {
    display: flex;
    flex-direction: column;
    gap: 4px;
    font-size: 12px;
  }
  .ctrl-row label {
    display: flex;
    justify-content: space-between;
    color: var(--muted);
  }
  input[type="range"] {
    width: 100%;
    accent-color: var(--acento);
  }
  .dpad {
    display: grid;
    grid-template-columns: repeat(3, 56px);
    grid-template-rows: repeat(2, 50px);
    gap: 6px;
    justify-content: center;
    margin-top: 6px;
  }
  .dpad button {
    font-size: 16px;
    font-weight: 700;
    border-radius: 10px;
  }
  .msg {
    font-size: 12px;
    color: var(--acento);
    min-height: 16px;
  }
</style>
</head>
<body>
  <div class="topbar">
    <div class="brand">
      <span>MURPHY-CORE SUPAPLEX RETRO</span>
      <span class="badge">PARTE 9 • MOTOR FRACTAL</span>
    </div>
    <div class="stats">
      <div class="stat-pill">Infotrones: <strong id="hud-info">0 / 0</strong></div>
      <div class="stat-pill">Movimientos: <strong id="hud-mov">0</strong></div>
      <div class="stat-pill">Semilla: <strong id="hud-sem">101</strong></div>
      <div class="stat-pill">Estado: <strong id="hud-estado">ACTIVO</strong></div>
    </div>
  </div>

  <div class="layout">
    <div class="stage-box">
      <div class="canvas-wrap">
        <canvas id="fractalCanvas" width="960" height="600"></canvas>
      </div>
      <div class="controls-bar">
        <div class="btn-group">
          <button class="primario" id="btn-regenerar">Generar Fractal</button>
          <button id="btn-semilla-rnd">Semilla Aleatoria</button>
          <button id="btn-reiniciar-pos">Reiniciar Posición</button>
          <button id="btn-toggle-campo">Ver Campo Fractal</button>
        </div>
        <div class="msg" id="estado-msg">Usa WASD / Flechas o el pad táctil para mover a Murphy.</div>
      </div>

      <div class="dpad">
        <button id="btn-morder" title="Comer / Limpiar">⚡</button>
        <button id="btn-arriba">▲</button>
        <button id="btn-soltar" title="Soltar Zonk">●</button>
        <button id="btn-izq">◀</button>
        <button id="btn-abajo">▼</button>
        <button id="btn-der">▶</button>
      </div>
    </div>

    <div class="sidebar">
      <div class="ctrl-row">
        <label><span>Preset Fractal</span></label>
        <select id="sel-preset">
          <option value="mandelbrot_laberinto">Laberinto Mandelbrot</option>
          <option value="julia_nucleo">Núcleo Julia Cuántico</option>
          <option value="sierpinski_fortaleza">Fortaleza Sierpinski</option>
          <option value="ondas_armonicas">Ondas Armónicas Retro</option>
        </select>
      </div>

      <div class="ctrl-row">
        <label><span>Algoritmo</span></label>
        <select id="sel-modo">
          <option value="mandelbrot">Mandelbrot</option>
          <option value="julia">Conjunto de Julia</option>
          <option value="sierpinski">Sierpinski</option>
          <option value="armonico">Armónico</option>
        </select>
      </div>

      <div class="ctrl-row">
        <label><span>Paleta Visual</span></label>
        <select id="sel-paleta">
          <option value="clasico">Supaplex Clásico CRT</option>
          <option value="nebulosa">Nebulosa Fractálica</option>
          <option value="amara">Cobre & Circuito</option>
        </select>
      </div>

      <div class="ctrl-row">
        <label><span>Semilla</span><span id="val-semilla">101</span></label>
        <input type="number" id="inp-semilla" value="101" min="1" max="999999" />
      </div>

      <div class="ctrl-row">
        <label><span>Iteraciones</span><span id="val-iter">36</span></label>
        <input type="range" id="rng-iter" min="8" max="96" value="36" />
      </div>

      <div class="ctrl-row">
        <label><span>Zoom / Escala</span><span id="val-escala">2.75</span></label>
        <input type="range" id="rng-escala" min="0.6" max="5.0" step="0.05" value="2.75" />
      </div>

      <div class="ctrl-row">
        <label><span>Centro X</span><span id="val-cx">-0.52</span></label>
        <input type="range" id="rng-cx" min="-2.0" max="1.5" step="0.02" value="-0.52" />
      </div>

      <div class="ctrl-row">
        <label><span>Centro Y</span><span id="val-cy">0.00</span></label>
        <input type="range" id="rng-cy" min="-1.5" max="1.5" step="0.02" value="0.00" />
      </div>

      <div class="ctrl-row">
        <label><span>Simetría</span></label>
        <select id="sel-simetria">
          <option value="espejo_x">Espejo Horizontal (X)</option>
          <option value="espejo_y">Espejo Vertical (Y)</option>
          <option value="cuadrante">Cuadrante (4x)</option>
          <option value="ninguna">Sin Simetría</option>
        </select>
      </div>
    </div>
  </div>

<script>
(() => {
  const PALETAS = __PALETAS_JSON__;
  const PRESETS = __PRESETS_JSON__;

  const canvas = document.getElementById("fractalCanvas");
  const ctx = canvas.getContext("2d");

  let estado = {
    grid: [],
    campo: [],
    ancho: 32,
    alto: 20,
    mx: 2,
    my: 2,
    movimientos: 0,
    recolectados: 0,
    totales: 0,
    verCampo: false,
    paleta: "clasico",
    victoria: false,
    tick: 0,
  };

  function paramsActuales() {
    return {
      ancho: 32,
      alto: 20,
      modo: document.getElementById("sel-modo").value,
      semilla: parseInt(document.getElementById("inp-semilla").value || "101", 10),
      iteraciones: parseInt(document.getElementById("rng-iter").value || "36", 10),
      escala: parseFloat(document.getElementById("rng-escala").value || "2.75"),
      centro_x: parseFloat(document.getElementById("rng-cx").value || "-0.52"),
      centro_y: parseFloat(document.getElementById("rng-cy").value || "0.0"),
      simetria: document.getElementById("sel-simetria").value,
      suavizado: true,
    };
  }

  function sincronizarEtiquetas() {
    const p = paramsActuales();
    document.getElementById("val-semilla").textContent = p.semilla;
    document.getElementById("val-iter").textContent = p.iteraciones;
    document.getElementById("val-escala").textContent = p.escala.toFixed(2);
    document.getElementById("val-cx").textContent = p.centro_x.toFixed(2);
    document.getElementById("val-cy").textContent = p.centro_y.toFixed(2);
    document.getElementById("hud-sem").textContent = p.semilla;
  }

  async function cargarFractal() {
    sincizarEtiquetas();
    const p = paramsActuales();
    const qs = new URLSearchParams(p).toString();
    const res = await fetch("/api/parte-9/fractal/generar?" + qs);
    const data = await res.json();

    estado.grid = data.grid;
    estado.campo = data.campo_fractal;
    estado.ancho = data.ancho;
    estado.alto = data.alto;
    estado.mx = data.inicio.x;
    estado.my = data.inicio.y;
    estado.movimientos = 0;
    estado.recolectados = 0;
    estado.totales = data.infotrones_totales;
    estado.victoria = false;

    actualizarHUD("ACTIVO");
    document.getElementById("estado-msg").textContent =
      `Fractal ${data.modo.toUpperCase()} listo — ${data.infotrones_totales} infotrones.`;
    dibujar();
  }

  function actualizarHUD(textoEstado) {
    document.getElementById("hud-info").textContent = `${estado.recolectados} / ${estado.totales}`;
    document.getElementById("hud-mov").textContent = estado.movimientos;
    if (textoEstado) document.getElementById("hud-estado").textContent = textoEstado;
  }

  function aplicarGravedadSimple() {
    for (let y = estado.alto - 2; y >= 1; y--) {
      for (let x = 1; x < estado.ancho - 1; x++) {
        const c = estado.grid[y][x];
        if (c === 2 || c === 3) {
          if (estado.grid[y + 1][x] === 0 && !(x === estado.mx && y + 1 === estado.my)) {
            estado.grid[y + 1][x] = c;
            estado.grid[y][x] = 0;
          }
        }
      }
    }
  }

  function moverMurphy(dx, dy) {
    if (estado.victoria) return;
    const nx = estado.mx + dx;
    const ny = estado.my + dy;
    if (ny < 0 || ny >= estado.alto || nx < 0 || nx >= estado.ancho) return;

    const destino = estado.grid[ny][nx];
    if (destino === 4 || destino === 7) {
      document.getElementById("estado-msg").textContent = "Bloqueado por estructura metálica.";
      return;
    }

    // Empujar zonk horizontalmente si hay espacio vacío
    if (destino === 2 && dy === 0) {
      const ex = nx + dx;
      if (ex > 0 && ex < estado.ancho - 1 && estado.grid[ny][ex] === 0) {
        estado.grid[ny][ex] = 2;
        estado.grid[ny][nx] = 0;
      } else {
        return;
      }
    } else if (destino === 2) {
      return;
    }

    if (destino === 3) {
      estado.recolectados += 1;
      document.getElementById("estado-msg").textContent =
        `¡Infotron recolectado! (${estado.recolectados}/${estado.totales})`;
    }

    if (destino === 5) {
      estado.victoria = true;
      actualizarHUD("COMPLETADO");
      document.getElementById("estado-msg").textContent =
        "¡Salida alcanzada en nivel fractal!";
    }

    estado.grid[estado.my][estado.mx] = 0;
    estado.mx = nx;
    estado.my = ny;
    estado.grid[estado.my][estado.mx] = 8;
    estado.movimientos += 1;

    aplicarGravedadSimple();
    actualizarHUD(estado.victoria ? "COMPLETADO" : "ACTIVO");
    dibujar();
  }

  function dibujar() {
    const pal = PALETAS[estado.paleta] || PALETAS.clasico;
    const cw = canvas.width / Math.max(1, estado.ancho);
    const ch = canvas.height / Math.max(1, estado.alto);

    ctx.fillStyle = pal.fondo;
    ctx.fillRect(0, 0, canvas.width, canvas.height);

    for (let y = 0; y < estado.alto; y++) {
      for (let x = 0; x < estado.ancho; x++) {
        const px = x * cw;
        const py = y * ch;
        const celda = estado.grid[y][x];

        if (estado.verCampo && estado.campo[y]) {
          const v = estado.campo[y][x] || 0;
          const lum = Math.floor(v * 190);
          ctx.fillStyle = `rgb(${Math.floor(lum * 0.45)}, ${Math.floor(lum * 0.75)}, ${lum})`;
          ctx.fillRect(px, py, cw + 0.5, ch + 0.5);
        }

        if (celda === 1) {
          ctx.fillStyle = pal.base;
          ctx.fillRect(px + 2, py + 2, cw - 4, ch - 4);
        } else if (celda === 4) {
          ctx.fillStyle = pal.pared;
          ctx.fillRect(px + 1, py + 1, cw - 2, ch - 2);
        } else if (celda === 7) {
          ctx.fillStyle = pal.port;
          ctx.fillRect(px + 3, py + 3, cw - 6, ch - 6);
        } else if (celda === 2) {
          ctx.fillStyle = pal.zonk;
          ctx.beginPath();
          ctx.arc(px + cw / 2, py + ch / 2, Math.min(cw, ch) * 0.36, 0, Math.PI * 2);
          ctx.fill();
        } else if (celda === 3) {
          ctx.fillStyle = pal.infotron;
          ctx.beginPath();
          ctx.moveTo(px + cw / 2, py + 4);
          ctx.lineTo(px + cw - 4, py + ch / 2);
          ctx.lineTo(px + cw / 2, py + ch - 4);
          ctx.lineTo(px + 4, py + ch / 2);
          ctx.closePath();
          ctx.fill();
        } else if (celda === 5) {
          ctx.fillStyle = pal.salida;
          ctx.fillRect(px + 3, py + 3, cw - 6, ch - 6);
        } else if (celda === 6) {
          ctx.fillStyle = pal.tijera;
          ctx.beginPath();
          ctx.arc(px + cw / 2, py + ch / 2, Math.min(cw, ch) * 0.32, 0, Math.PI * 2);
          ctx.fill();
        } else if (celda === 8) {
          ctx.fillStyle = pal.murphy;
          ctx.beginPath();
          ctx.arc(px + cw / 2, py + ch / 2, Math.min(cw, ch) * 0.40, 0.25 * Math.PI, 1.75 * Math.PI);
          ctx.lineTo(px + cw / 2, py + ch / 2);
          ctx.closePath();
          ctx.fill();
        }
      }
    }
  }

  document.getElementById("sel-preset").addEventListener("change", (e) => {
    const pr = PRESETS[e.target.value];
    if (!pr) return;
    document.getElementById("sel-modo").value = pr.modo;
    document.getElementById("inp-semilla").value = pr.semilla;
    document.getElementById("rng-iter").value = pr.iteraciones;
    document.getElementById("rng-escala").value = pr.escala;
    document.getElementById("rng-cx").value = pr.centro_x;
    document.getElementById("rng-cy").value = pr.centro_y;
    document.getElementById("sel-simetria").value = pr.simetria;
    cargarFractal();
  });

  document.getElementById("sel-paleta").addEventListener("change", (e) => {
    estado.paleta = e.target.value;
    dibujar();
  });

  document.getElementById("btn-regenerar").addEventListener("click", cargarFractal);
  document.getElementById("btn-semilla-rnd").addEventListener("click", () => {
    document.getElementById("inp-semilla").value = Math.floor(Math.random() * 90000) + 100;
    cargarFractal();
  });
  document.getElementById("btn-reiniciar-pos").addEventListener("click", cargarFractal);
  document.getElementById("btn-toggle-campo").addEventListener("click", () => {
    estado.verCampo = !estado.verCampo;
    dibujar();
  });

  for (const id of ["sel-modo", "inp-semilla", "rng-iter", "rng-escala", "rng-cx", "rng-cy", "sel-simetria"]) {
    document.getElementById(id).addEventListener("input", sincronizarEtiquetas);
    document.getElementById(id).addEventListener("change", cargarFractal);
  }

  document.getElementById("btn-arriba").addEventListener("click", () => moverMurphy(0, -1));
  document.getElementById("btn-abajo").addEventListener("click", () => moverMurphy(0, 1));
  document.getElementById("btn-izq").addEventListener("click", () => moverMurphy(-1, 0));
  document.getElementById("btn-der").addEventListener("click", () => moverMurphy(1, 0));

  window.addEventListener("keydown", (e) => {
    if (["ArrowUp", "KeyW"].includes(e.code)) { e.preventDefault(); moverMurphy(0, -1); }
    else if (["ArrowDown", "KeyS"].includes(e.code)) { e.preventDefault(); moverMurphy(0, 1); }
    else if (["ArrowLeft", "KeyA"].includes(e.code)) { e.preventDefault(); moverMurphy(-1, 0); }
    else if (["ArrowRight", "KeyD"].includes(e.code)) { e.preventDefault(); moverMurphy(1, 0); }
    else if (e.code === "KeyR") { cargarFractal(); }
  });

  cargarFractal();
})();
</script>
</body>
</html>
""".replace("__PALETAS_JSON__", json.dumps(FRACTAL_PALETAS)).replace("__PRESETS_JSON__", json.dumps(FRACTAL_PRESETS))


@app.route("/api/parte-9/fractal/generar", methods=["GET"])
def api_parte_9_fractal_generar():
    preset_id = request.args.get("preset", "").strip()
    base = dict(FRACTAL_PRESETS.get(preset_id, FRACTAL_PRESETS["mandelbrot_laberinto"]))

    data = generar_mapa_fractal(
        ancho=request.args.get("ancho", 32, type=int),
        alto=request.args.get("alto", 20, type=int),
        modo=request.args.get("modo", base["modo"], type=str),
        semilla=request.args.get("semilla", base["semilla"], type=int),
        iteraciones=request.args.get("iteraciones", base["iteraciones"], type=int),
        escala=request.args.get("escala", base["escala"], type=float),
        centro_x=request.args.get("centro_x", base["centro_x"], type=float),
        centro_y=request.args.get("centro_y", base["centro_y"], type=float),
        julia_cr=request.args.get("julia_cr", base.get("julia_cr", -0.7269), type=float),
        julia_ci=request.args.get("julia_ci", base.get("julia_ci", 0.1889), type=float),
        densidad_zonks=request.args.get("densidad_zonks", base["densidad_zonks"], type=float),
        densidad_infotrones=request.args.get("densidad_infotrones", base["densidad_infotrones"], type=float),
        densidad_tijeras=request.args.get("densidad_tijeras", base["densidad_tijeras"], type=float),
        simetria=request.args.get("simetria", base["simetria"], type=str),
        suavizado=request.args.get("suavizado", "true").lower() in ("1", "true", "yes", "si"),
    )
    return jsonify(data)


@app.route("/api/parte-9/fractal/presets", methods=["GET"])
def api_parte_9_fractal_presets():
    return jsonify({
        "motor": MOTOR_FRACTAL_NOMBRE,
        "parte": PARTE_NOVENA,
        "presets": FRACTAL_PRESETS,
        "paletas": FRACTAL_PALETAS,
    })


@app.route("/juego/fractal", methods=["GET"])
def ruta_parte_9_motor_fractal():
    return Response(HTML_MOTOR_FRACTAL, mimetype="text/html")

if __name__ == "__main__":
    puerto_arranque = parsear_entero_seguro(
        leer_env_limpio("PORT", str(DEFAULT_PORT)),
        defecto=DEFAULT_PORT,
        minimo=1,
        maximo=65535,
    )
    host_arranque = leer_env_limpio("HOST", DEFAULT_HOST) or DEFAULT_HOST
    debug_arranque = leer_env_limpio("CPF_DEBUG", "false").lower() in (
        "1",
        "true",
        "yes",
        "si",
        "on",
    )

    escribir_evento_log(
        mensaje=f"Iniciando servidor {PROYECTO_NOMBRE} en {host_arranque}:{puerto_arranque}",
        nivel="INFO",
        categoria="SERVIDOR",
        metadatos={"debug": debug_arranque, "etapa": ETAPA_ACTUAL},
    )
    app.run(host=host_arranque, port=puerto_arranque, debug=debug_arranque)
