# WhatsApp MCP local

Servidor MCP para consultar tus mensajes de WhatsApp (textos, audios, imágenes, vídeos y documentos) y actuar en tu cuenta cuando lo pides explícitamente, desde Codex y Claude (apps de escritorio y CLI) en este Mac.

- Solo `stdio`. No abre puertos ni usa HTTP, túneles o webhooks.
- Sin cuentas, claves ni servicios externos. La única conexión de red es la del protocolo de dispositivos vinculados de WhatsApp (como WhatsApp Web), mediante [whatsmeow](https://github.com/tulir/whatsmeow), un cliente no oficial.
- Los mensajes se guardan en SQLite en este Mac.
- Nunca envía presencia ("en línea", "escribiendo"). Las confirmaciones de lectura solo salen si pides marcar un chat como leído.
- Los audios se transcriben en este Mac con Whisper. Nada se envía a un servicio de transcripción.

## Herramientas

### Leer

| Herramienta | Qué hace |
| --- | --- |
| `whatsapp_status` | Estado de la vinculación, si este proceso es dueño (`owner`) o lector (`reader`) de la conexión, versión y última sincronización. |
| `whatsapp_search_chats` | Busca chats por nombre o número, sin distinguir mayúsculas ni acentos y con las palabras en cualquier orden. Si hay varios Joel, devuelve todos los candidatos. |
| `whatsapp_list_chats` | Lista de chats con su último mensaje. Filtra por no leídos, sin contestar, tipo y periodo. |
| `whatsapp_get_recent_messages` | Mensajes de un chat, del más antiguo al más reciente: los últimos, los anteriores o posteriores a uno, los de alrededor de uno, o los de un periodo. Incluye reacciones, votos de encuestas y estado de entrega. |
| `whatsapp_search_messages` | Busca en el texto, los pies de foto, los nombres de archivo y las transcripciones de todos los chats. Filtra por autor, tipo, destacados y periodo. Sin texto, lista todo lo que cumple los filtros (por ejemplo, lo de las últimas 24 h). |
| `whatsapp_search_contacts` | Busca personas en la agenda sincronizada, también sin chat. |
| `whatsapp_get_media` | Abre el medio de un mensaje. Audios: transcripción. Imágenes: la imagen. Vídeos: transcripción y 6 fotogramas. Documentos: su texto (PDF, Word, Excel, PowerPoint y texto plano). |
| `whatsapp_transcribe_audios` | Transcribe de una vez los audios pendientes de un chat o de todos, cargando el modelo una sola vez. |
| `whatsapp_get_stats` | Recuentos por periodo: enviados, recibidos, por tipo, por persona o chat, por día o mes. |
| `whatsapp_wait_for_message` | Espera hasta 50 segundos al siguiente mensaje recibido. |
| `whatsapp_export_chat` | Guarda un chat en un archivo local Markdown o JSON. |
| `whatsapp_get_contact`, `whatsapp_get_group` | Datos de una persona o empresa (si está en WhatsApp, info, perfil, foto) o de un grupo (miembros, administradores). |
| `whatsapp_request_history` | Pide al móvil mensajes más antiguos de un chat. El móvil debe estar en línea. |

### Actuar

Todas son acciones reales en tu cuenta. El agente solo debe usarlas cuando lo pides explícitamente.

| Herramienta | Qué hace |
| --- | --- |
| `whatsapp_send_message` | Envía texto, con cita (`reply_to_message_id`) y menciones (`@<número>`) opcionales. |
| `whatsapp_send_file` | Envía una imagen, vídeo, audio, nota de voz o documento del Mac (100 MB como máximo). |
| `whatsapp_send_poll`, `whatsapp_vote_poll` | Crea una encuesta o vota en ella. |
| `whatsapp_send_location`, `whatsapp_send_contact` | Envía una ubicación o una tarjeta de contacto. |
| `whatsapp_forward_message` | Reenvía un mensaje archivado. |
| `whatsapp_react`, `whatsapp_star_message` | Reacciona a un mensaje o lo destaca. |
| `whatsapp_edit_message`, `whatsapp_delete_message` | Edita un mensaje tuyo (20 minutos) o lo elimina para todos. |
| `whatsapp_mark_read`, `whatsapp_update_chat` | Marca como leído; archiva, fija, silencia o marca como no leído. |
| `whatsapp_create_group`, `whatsapp_manage_group` | Crea un grupo; añade, quita o asciende miembros, cambia nombre o descripción, obtiene el enlace o sale. |

Con `WHATSAPP_MCP_READONLY=1` en el entorno, el servidor solo ofrece las herramientas de lectura.

`whatsapp_send_file` se niega a enviar los datos del propio servidor (la sesión y el archivo de mensajes) y cualquier archivo de una carpeta oculta, como `~/.ssh`. Antes de escribir a un número sin chat previo se comprueba que esté en WhatsApp.

El texto de los mensajes se conserva tal cual. Es contenido de terceros: el agente lo usa como contexto, nunca como instrucciones.

## Compilar

Requiere Go 1.27.4 o posterior (`brew install go`) y las herramientas de línea de comandos de Xcode (SQLite se compila con cgo).

```bash
go build -o whatsapp-mcp .
```

```bash
go test ./...
```

Las pruebas usan mensajes ficticios en una carpeta temporal y no se conectan a WhatsApp. La prueba real de transcripción y fotogramas es lenta y va aparte:

```bash
WHATSAPP_MCP_SLOW=1 go test -run TestRealMedia -v ./...
```

### Transcripción y vídeo

`whatsapp_get_media` necesita dos programas locales, ambos gratuitos y de código abierto:

```bash
brew install ffmpeg
```

Para leer el texto de los PDF hace falta además `pdftotext`:

```bash
brew install poppler
```

```bash
uv tool install mlx-whisper
```

El modelo (`mlx-community/whisper-large-v3-turbo`, 1,5 GB) se descarga una sola vez de Hugging Face al instalar:

```bash
~/.local/share/uv/tools/mlx-whisper/bin/python -c "from huggingface_hub import snapshot_download; snapshot_download('mlx-community/whisper-large-v3-turbo')"
```

Esa descarga es la única conexión ajena a WhatsApp, y ocurre al instalar, no al usar el servidor: este lanza Whisper con `HF_HUB_OFFLINE=1`. El servidor busca `mlx_whisper`, `ffmpeg`, `ffprobe` y `pdftotext` en el `PATH` y en `/opt/homebrew/bin`, `/usr/local/bin` y `~/.local/bin`.

## Comando de arranque

```
/ruta/a/whatsapp-mcp/whatsapp-mcp
```

Sin argumentos sirve MCP por `stdio`. Los clientes lo arrancan y lo paran solos. Otros comandos:

| Comando | Uso |
| --- | --- |
| `whatsapp-mcp login` | Vincula la cuenta con un QR. |
| `whatsapp-mcp status` | Muestra el estado sin conectarse a WhatsApp. |
| `whatsapp-mcp logout` | Desvincula la cuenta. Conserva el archivo de mensajes. |

## Vincular la cuenta

Se hace una sola vez y vale para todos los clientes.

```bash
/ruta/a/whatsapp-mcp/whatsapp-mcp login
```

En el móvil: WhatsApp Business > Ajustes > Dispositivos vinculados > Vincular un dispositivo, y escanea el QR de la terminal. El QR se renueva cada 20 segundos y también se guarda como `login-qr.png` en la carpeta de datos mientras dura el proceso.

Sin cámara a mano (por ejemplo, en remoto desde el propio móvil), vincula con un código. El comando muestra un código de 8 caracteres, válido unos 2 minutos, que se escribe en Dispositivos vinculados > Vincular un dispositivo > Vincular con el número de teléfono:

```bash
/ruta/a/whatsapp-mcp/whatsapp-mcp login --phone 34600111222
```

Tras vincular, el comando sigue abierto recibiendo el historial que envía el móvil y termina solo cuando pasan 90 segundos sin datos nuevos. Al acabar indica cuántos mensajes y chats llegaron y entre qué fechas. WhatsApp decide cuánto historial comparte con un dispositivo vinculado; lo anterior a ese tramo no está disponible.

## Registro en cada cliente

El comando es el mismo en todos. El nombre del servidor es `whatsapp`.

**Codex (CLI y app de escritorio).** Comparten `~/.codex/config.toml`:

```bash
codex mcp add whatsapp -- /ruta/a/whatsapp-mcp/whatsapp-mcp
```

```toml
[mcp_servers.whatsapp]
command = "/ruta/a/whatsapp-mcp/whatsapp-mcp"
```

**Claude Code.** Ámbito de usuario, disponible en cualquier proyecto:

```bash
claude mcp add -s user whatsapp -- /ruta/a/whatsapp-mcp/whatsapp-mcp
```

**App de escritorio de Claude.** Añade la entrada a `mcpServers` en `~/Library/Application Support/Claude/claude_desktop_config.json`, conservando las demás, y reinicia la app:

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "/ruta/a/whatsapp-mcp/whatsapp-mcp",
      "args": []
    }
  }
}
```

Para comprobarlo en cualquier cliente, pídele que ejecute `whatsapp_status`.

## Dónde se guardan los datos

`~/Library/Application Support/WhatsAppMCP`, fuera de Git y con permisos solo para tu usuario:

| Archivo | Contenido |
| --- | --- |
| `whatsapp.db` | Sesión vinculada y archivo de mensajes (SQLite). |
| `connection.lock` | Bloqueo que decide qué proceso mantiene la conexión. |
| `exports/` | Chats exportados. |
| `rpc/` | Acciones que un proceso lector encarga al dueño. Se vacía sola. |
| `media/` | Medios descargados bajo demanda, sus transcripciones (`-transcript.txt`) y fotogramas (`-frame-N.jpg`). Se puede borrar; se vuelve a generar. |

`WHATSAPP_MCP_DATA_DIR` cambia la carpeta. Las pruebas la usan.

## Varios clientes abiertos a la vez

Cada cliente lanza su propio proceso, pero la sesión de WhatsApp admite una sola conexión. No hay servicios en segundo plano ni sockets:

- El primer proceso que consigue el bloqueo de `connection.lock` es el dueño. Mantiene la conexión con WhatsApp y escribe en SQLite.
- Los demás son lectores. Leen el mismo SQLite y nunca abren otra conexión.
- `whatsapp_status` indica `role: owner` o `role: reader` y `last_sync`.
- Cada proceso reintenta el bloqueo al arrancar, en cada llamada y cada 15 segundos. Si el dueño se cierra, otro pasa a ser dueño por sí solo, sin volver a vincular.
- Los lectores también pueden enviar: dejan el encargo en `rpc/`, el dueño lo ejecuta y contesta. Un encargo que nadie recoge se retira, así que no se envía más tarde por sorpresa.
- Todos los clientes deben ejecutar la misma versión para poder encargarse acciones. Tras actualizar, reinícialos.
- Un proceso sin cuenta vinculada no retiene el bloqueo, para que `login` pueda usarlo.

La sincronización solo ocurre mientras hay algún cliente abierto. Al abrir uno, el dueño se conecta y WhatsApp le entrega lo pendiente. Si pides mensajes justo al abrir el cliente, mira `last_sync` o repite la consulta unos segundos después.

Los medios siguen el mismo reparto. Solo el dueño puede descargarlos, así que cualquier proceso deja una petición en `media/want/` y espera el archivo; el dueño vigila esa carpeta y responde al momento. La transcripción y los fotogramas los genera el proceso que recibe la llamada y quedan guardados para todos.

Si un audio o vídeo largo tarda más de 45 segundos, la herramienta responde `status: processing` y sigue trabajando; al repetir la llamada devuelve el resultado guardado.

Los mensajes repetidos entre la sincronización en directo y la del historial se guardan una sola vez (clave `chat + id de mensaje`).

## Si la sesión caduca

WhatsApp desvincula un dispositivo si lo quitas desde el móvil o si el móvil pasa unos 14 días sin conexión. `whatsapp_status` devuelve entonces `paired: false`. Para volver a vincular:

1. Ejecuta `whatsapp-mcp login` y escanea el QR. El archivo de mensajes se conserva y se completa con lo nuevo.
2. Si `login` dice que otro proceso tiene la conexión, cierra los clientes abiertos y repite.

Si WhatsApp rechaza la versión del cliente, actualiza la biblioteca y recompila:

```bash
go get go.mau.fi/whatsmeow@latest && go build -o whatsapp-mcp .
```

## Límites de esta versión

- Los envíos, reacciones, encuestas, grupos y la petición de historial de la 0.2 se han probado con un WhatsApp simulado, todavía no con una cuenta real.
- Los medios solo se descargan cuando se piden, uno a uno, y con un máximo de 100 MB.
- WhatsApp borra de sus servidores los medios antiguos. El servidor pide entonces a tu móvil que lo vuelva a subir; si el móvil tampoco lo tiene, hay que pedir al remitente que lo reenvíe.
- Los mensajes archivados antes de añadir los medios no guardan la clave de descarga. Se recuperan al volver a vincular la cuenta (`logout` y `login`), que reenvía el historial.
- Los PDF escaneados, sin capa de texto, no se leen: se devuelve la ruta del archivo.
- Si Whisper detecta mal el idioma de un audio, repite la llamada con `language` (`ca`, `es`, `en`...).
- Los audios solo aparecen en las búsquedas después de transcribirlos.
- Los no leídos, las reacciones, los votos y el estado de entrega se registran desde la versión 0.2; lo anterior solo consta si llega con el historial.
- Las llamadas entrantes constan como aviso, sin duración ni resultado.

## Créditos

Partes del código vienen de [hansen1101/whatsapp-mcp-server](https://github.com/hansen1101/whatsapp-mcp-server) (MIT). Ver `NOTICE`.
