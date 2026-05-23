// FILE TRANSFER SERVER - STARTER CODE  /  الكود البدئي للخادم
// =================================================================
//
// Search for "TODO-S" markers and implement them in order.
// ابحث عن العلامات "TODO-S" واستكمل التنفيذ بالترتيب.
//
// Compile:
//   javac -encoding UTF-8 -cp "lib/*" -d bin src/FileTransferServer.java
// Run / للتشغيل:
//   java -cp "bin;lib/*" FileTransferServer    (Windows)
//   java -cp "bin:lib/*" FileTransferServer    (Linux / Mac)
//
// Required jars in lib/ / المكتبات المطلوبة:
//   Java-WebSocket-1.6.0.jar   (WebSocket server library)
//   slf4j-api-2.0.13.jar       (logging API used by Java-WebSocket)
//   slf4j-simple-2.0.13.jar    (simple logging implementation)
//   json-20231013.jar          (JSON parsing)

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.json.JSONArray;
import org.json.JSONObject;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;

public class FileTransferServer {

    // ==============================================================
    // ENTRY POINT  /  نقطة الدخول
    // ==============================================================
    public static void main(String[] args) throws Exception {
        System.out.println("=== File Transfer System ===");

        // ─────────────────────────────────────────────────────
        // TODO-S1 — Server lifecycle
        // ─────────────────────────────────────────────────────
        // Build the server, start it, wait for ENTER, then stop it.

        FileServer server = new FileServer();  // <-- replace / استبدل هذا

server.start();
        System.out.println("Press ENTER to stop...");
        new BufferedReader(new InputStreamReader(System.in)).readLine();

        if (server != null) server.stop();
    }

    // ==============================================================
    // FILE SERVER  /  الخادم الرئيسي
    // ==============================================================
    public static class FileServer {

        // -- Configuration / الإعدادات -------------------------------
        private final int httpPort;
        private final int wsPort;
        private final int udpPort;

        // Storage location for uploaded files
        // مسار تخزين الملفات المرفوعة
        public final Path storagePath = Paths.get(System.getProperty("user.dir"), "FileStorage");

        // -- Servers / الخوادم ---------------------------------------
        private HttpServer       httpServer;       // com.sun.net.httpserver
        private DashboardWsServer wsServer;        // Java-WebSocket library
        private DatagramSocket   udpSocket;        // for UDP discovery broadcast

        // -- Shared state / الحالة المشتركة --------------------------
        // Username -> Base64(SHA-256(password)) 
        // اسم المستخدم -> القيمة المُجزَّأة لكلمة المرور.
        public final Map<String, String> users = new ConcurrentHashMap<>();

        public final Map<String, ClientSession>    activeClients   = new ConcurrentHashMap<>();
        public final Map<String, FileTransferInfo> activeTransfers = new ConcurrentHashMap<>();
        private final Deque<String> activityLogs = new ConcurrentLinkedDeque<>();

        private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2,
                r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
        private ExecutorService httpExecutor;
        private final long startedAt = System.currentTimeMillis();
        private volatile boolean running;

        public FileServer() { this(8080, 8081, 8889); }

        public FileServer(int httpPort, int wsPort, int udpPort) {
            this.httpPort = httpPort;
            this.wsPort   = wsPort;
            this.udpPort  = udpPort;

            // ─────────────────────────────────────────────────
            // TODO-S2 — Seed users + create storage directory
            // ─────────────────────────────────────────────────
            // Add user1/password1 and user2/password2 to `users` (hash
            // each password with the provided hashPassword helper).
            // Then ensure storagePath exists on disk.
            // Required users / المستخدمون المطلوبون:
            //     "user1" -> "password1"
            //     "user2" -> "password2"
            users.put("user1", hashPassword("password1"));
            users.put("user2", hashPassword("password2"));

            try { Files.createDirectories(storagePath); } catch (IOException e) { throw new RuntimeException(e); }
        }

        // -----------------------------------------------------------
        // Start the three listeners / تشغيل الخوادم الثلاثة
        // -----------------------------------------------------------
        public void start() throws IOException {
            running = true;

            // 1) HTTP server — from the JDK (com.sun.net.httpserver).
            //    See HttpServer-Guide.md for how this differs from a
            //    raw ServerSocket-based HTTP server.
            
            httpServer = HttpServer.create(new InetSocketAddress(httpPort), 0);
            httpServer.createContext("/",        new RootHandler());
            httpServer.createContext("/api/files", new FilesHandler());
            httpServer.createContext("/api/logout", new LogoutHandler());
            httpExecutor = Executors.newCachedThreadPool(
                    r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
            httpServer.setExecutor(httpExecutor);
            httpServer.start();

            // 2) WebSocket server — Java-WebSocket library on its own port.
            
            wsServer = new DashboardWsServer(new InetSocketAddress(wsPort));
            wsServer.setReuseAddr(true);
            wsServer.start();

            // 3) UDP socket for broadcast.
            //    مقبس UDP لبث رسائل الاكتشاف.
            udpSocket = new DatagramSocket();
            udpSocket.setBroadcast(true);

            System.out.println("HTTP server         on port " + httpPort);
            System.out.println("WebSocket server    on port " + wsPort);
            System.out.println("UDP discovery       on port " + udpPort);

            scheduler.scheduleAtFixedRate(this::udpBroadcastTick, 0, 5, TimeUnit.SECONDS);
            scheduler.scheduleAtFixedRate(this::wsBroadcastTick,  1, 1, TimeUnit.SECONDS);
        }

        public void stop() {
            running = false;
            scheduler.shutdownNow();
            if (httpServer != null) httpServer.stop(0);
            if (httpExecutor != null) httpExecutor.shutdownNow();
            if (udpSocket != null)  udpSocket.close();
            try { if (wsServer != null) wsServer.stop(1000); } catch (Exception ignored) {}
        }

        // -----------------------------------------------------------
        // Activity log used by the dashboard.
        // سجل النشاط الذي تعرضه لوحة المعلومات.
        public void log(String msg) {
            String ts = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
            activityLogs.addFirst(ts + " - " + msg);
            while (activityLogs.size() > 50) activityLogs.pollLast();
        }

        // ============================================================
        // PROVIDED — password hashing.
        // مُنفَّذة جاهزة — تجزئة كلمات المرور).
        // ============================================================
        public static String hashPassword(String password) {
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                byte[] digest = md.digest(password.getBytes(StandardCharsets.UTF_8));
                return Base64.getEncoder().encodeToString(digest);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        // ============================================================
        // BASIC AUTH  /  المصادقة الأساسية
        // ============================================================
        public String checkBasicAuth(HttpExchange exchange) {
            // ─────────────────────────────────────────────────
            // TODO-S3 — Verify HTTP Basic credentials
            // Read the "Authorization" header from the request.
            // If it starts with "Basic ", Base64-decode the rest, split
            // on ':' to get username and password. Hash the password
            // with hashPassword() and compare to users.get(username).
            // Return the username on success, or null on failure.
            //
            // APIs: exchange.getRequestHeaders().getFirst("Authorization"),
            //       Base64.getDecoder().

    String authHeader = exchange.getRequestHeaders().getFirst("Authorization");
    if (authHeader == null || !authHeader.startsWith("Basic ")) return null;

    try {
        String base64Credentials = authHeader.substring(6);
        byte[] decoded = Base64.getDecoder().decode(base64Credentials);
        String credentials = new String(decoded, StandardCharsets.UTF_8);
        
        String[] parts = credentials.split(":", 2);
        if (parts.length != 2) return null;

        String username = parts[0];
        String password = parts[1];

        String hashedPassword = users.get(username);
        if (hashedPassword != null && hashedPassword.equals(hashPassword(password))) {
            return username;
        }
    } catch (Exception e) {
        return null;
    }
            return null;
        }

        private void send401(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"FileTransfer\"");
            byte[] body = "Unauthorized".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(401, body.length);
            try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
        }

        // ============================================================
        // ROOT HANDLER — serves Dashboard.html for "/", 404 otherwise.
        // ============================================================
        private class RootHandler implements HttpHandler {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                try {
                    String path = exchange.getRequestURI().getPath();
                    if ("/".equals(path) && "GET".equals(exchange.getRequestMethod())) {
                        Path file = Paths.get(System.getProperty("user.dir"), "Dashboard.html");
                        byte[] body = Files.exists(file)
                                ? Files.readAllBytes(file)
                                : "<h1>Dashboard.html missing</h1>".getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().add("Content-Type", "text/html; charset=utf-8");
                        exchange.sendResponseHeaders(200, body.length);
                        try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
                    } else {
                        byte[] body = "Not found".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(404, body.length);
                        try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
                    }
                } finally { exchange.close(); }
            }
        }

        // ============================================================
        // /api/logout HANDLER — explicit logout endpoint
        //   POST /api/logout  →  204 No Content
        // Removes the client from activeClients ahead of the idle timer.
        // معالج /api/logout — تسجيل الخروج الصريح
        private class LogoutHandler implements HttpHandler {
            @Override public void handle(HttpExchange exchange) throws IOException {
                try {
                    String user = checkBasicAuth(exchange);
                    if (user == null) { send401(exchange); return; }
                    if (!"POST".equals(exchange.getRequestMethod())) {
                        exchange.sendResponseHeaders(405, -1);
                        return;
                    }
                    String ip = exchange.getRemoteAddress().getAddress().getHostAddress();
                    activeClients.remove(user + "@" + ip);
                    log(user + " logged out");
                    exchange.sendResponseHeaders(204, -1);
                } catch (Exception ex) {
                    log("Logout error: " + ex.getMessage());
                    try { exchange.sendResponseHeaders(500, -1); } catch (Exception ignored) {}
                } finally {
                    exchange.close();
                }
            }
        }

        // /api/files HANDLER — list / upload / download (auth required).
        // ============================================================
        private class FilesHandler implements HttpHandler {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                try {
                    String user = checkBasicAuth(exchange);
                    if (user == null) { send401(exchange); return; }

                    touchClient(exchange, user);   // (provided) track active client

                    String method = exchange.getRequestMethod();
                    String path   = exchange.getRequestURI().getPath();

                    if ("GET".equals(method) && "/api/files".equals(path)) {
                        handleListFiles(exchange, user);
                        return;
                    }
                    if (path.startsWith("/api/files/")) {
                        String name = path.substring("/api/files/".length());
                        if      ("POST".equals(method)) { handleUploadFile  (exchange, user, name); return; }
                        else if ("GET" .equals(method)) { handleDownloadFile(exchange, user, name); return; }
                    }
                    byte[] body = "Not found".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(404, body.length);
                    try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
                } catch (Exception ex) {
                    log("Route error: " + ex.getMessage());
                } finally {
                    exchange.close();
                }
            }
        }

        // ============================================================
        // GET /api/files  →  list file metadata
        // ============================================================
        private void handleListFiles(HttpExchange exchange, String user) throws IOException {
            // ─────────────────────────────────────────────────
            // TODO-S4 — GET /api/files (list files as JSON)
            // ─────────────────────────────────────────────────
            // Send it as a 200 response with Content-Type "application/json".
            //
            // APIs: storagePath.toFile().listFiles(), JSONArray, JSONObject,
            //       exchange.getResponseHeaders().add(...),
            //       exchange.sendResponseHeaders(status, length),
            //       exchange.getResponseBody().write(bytes).JSONArray fileList = new JSONArray();
    File[] files = storagePath.toFile().listFiles();
    JSONArray fileList = new JSONArray();
    
    if (files != null) {
        for (File f : files) {
            fileList.put(new JSONObject()
                    .put("name", f.getName())
                    .put("size", f.length())
                    .put("lastModified", new SimpleDateFormat())); 
        }
    }


            byte[] body = fileList.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) { out.write(body); }

            log(user + " listed files");
        }

        // ============================================================
        // POST /api/files/{name}  →  upload (request body = file bytes)
        //
        // FILE STREAMING PATTERN (matches your File Transfer lab):
        //   File + FileOutputStream + 64 KB byte[] + while-loop.
        //   نمط البث على دفعات: استخدم File
        //   و FileOutputStream ودفعات بحجم 64 كيلو بايت داخل حلقة while.
        // ============================================================
        private void handleUploadFile(HttpExchange exchange, String user, String name) throws IOException {
            String transferId = UUID.randomUUID().toString();
            FileTransferInfo info = new FileTransferInfo();
            info.fileName = name; info.username = user; info.direction = "Upload";
            activeTransfers.put(transferId, info);

            // Path traversal + size limits (provided)
            File safeUploadFile = safeFile(name);
            String lenHdr = exchange.getRequestHeaders().getFirst("Content-Length");
            long expected = (lenHdr != null) ? Long.parseLong(lenHdr) : -1;

            int reject = 0;
            if (safeUploadFile == null)              reject = 400;   // bad path
            else if (lenHdr == null)                 reject = 411;   // length required
            else if (expected < 0 || expected > MAX_UPLOAD_BYTES)
                                                     reject = 413;   // too large
            if (reject != 0) {
                activeTransfers.remove(transferId);  // don't leak the row
                try { exchange.sendResponseHeaders(reject, -1); }
                finally { exchange.close(); }
                return;
            }


        try (
            // ─────────────────────────────────────────────
                // TODO-S5 — POST /api/files/{name} (upload)
                // ─────────────────────────────────────────────
                // Stream the request body (Content-Length bytes) to a file
                // in storagePath, in 64 KB chunks. Update info.progress
                // after each chunk. Reply 201 when done.
                // NEVER load the whole file into memory.
                // What to figure out:
                //   - How many bytes are coming?           (Content-Length header)
                //   - Where do they go?                    (a File inside storagePath)
                //   - How do you copy them efficiently?    (the same File +
                //     FileOutputStream + 64 KB byte[] + while-loop pattern 
                //   - you READ from exchange.getRequestBody() and WRITE to FileOutputStream
                //   - How do you stop?                     (when you've read
                //     Content-Length bytes — count down a `remaining` counter)
                //   - How does the dashboard see progress? (after each chunk,
                //     update info.bytesTransferred and info.Progress
            
            
            InputStream in = exchange.getRequestBody();
            FileOutputStream fos = new FileOutputStream(safeUploadFile)) {
    
    byte[] buffer = new byte[65536]; // 64 KB
    int bytesRead;
    long totalRead = 0;

    while (totalRead < expected && (bytesRead = in.read(buffer)) != -1) {
        fos.write(buffer, 0, bytesRead);
        totalRead += bytesRead;
        info.bytesTransferred = totalRead;
        info.progress = (int) ((totalRead * 100) / expected);
    }
    exchange.sendResponseHeaders(201, -1); // 201 Created
}
            finally {
                info.completedAt = System.currentTimeMillis();
                ClientSession s = activeClients.get(user + "@" + exchange.getRemoteAddress().getAddress().getHostAddress());
                if (s != null) s.bytesTransferred += info.bytesTransferred;
                log(user + " uploaded " + name + " (" + formatSize(info.bytesTransferred) + ")");
            }
        }

        // ============================================================
        // GET /api/files/{name}  →  download (response body = file bytes)
        //
        // FILE STREAMING PATTERN (matches your File Transfer lab):
        //   File + FileInputStream + 64 KB byte[] + while-loop.
        //   نمط البث على دفعات: استخدم File و
        //   FileInputStream ودفعات بحجم 64 كيلو بايت داخل حلقة while.
        // ============================================================
        private void handleDownloadFile(HttpExchange exchange, String user, String name) throws IOException {
            File file = safeFile(name);
            if (file == null) { exchange.sendResponseHeaders(400, -1); exchange.close(); return; }
            if (!file.exists() || !file.isFile()) {
                byte[] body = "Not found".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(404, body.length);
                try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
                return;
            }

            String transferId = UUID.randomUUID().toString();
            FileTransferInfo info = new FileTransferInfo();
            info.fileName = name; info.username = user; info.direction = "Download";
            activeTransfers.put(transferId, info);

            exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, file.length());
            try (FileInputStream fis = new FileInputStream(file);
                    OutputStream out = exchange.getResponseBody()){
                // ─────────────────────────────────────────────
                // TODO-S6 — GET /api/files/{name} (download)
                // ─────────────────────────────────────────────
                // إرسال الملف في جسم الاستجابة
                // Stream the file as the response body in 64 KB chunks.
                // Send Content-Length (= file.length()) BEFORE the body.
                // Update info.progress after each chunk.
                // NEVER load the whole file into memory.
                // What to figure out:
                //   - How big is the file?                 (file.length())
                //   - What MIME type?                      (application/octet-stream
                //     because we don't know the file's true type)
                //   - When do you send headers?            (BEFORE the body —
                //     pass status and length to sendResponseHeaders)
                //   - How do you stream the body?          (the same File +
                //     FileInputStream + 64 KB byte[] + while-loop pattern from you READ from FileInputStream
                //     and WRITE to exchange.getResponseBody())
                //   - How does the dashboard see progress? (update
                //     info.bytesTransferred and info.progress after each chunk)
                //
                byte[] buffer = new byte[65536]; // 64 KB
                int bytesRead;
                long totalSent = 0;
                long fileSize = file.length();

    while ((bytesRead = fis.read(buffer)) != -1) {
        out.write(buffer, 0, bytesRead);
        totalSent += bytesRead;
        
        info.bytesTransferred = totalSent;
        info.progress = (int) ((totalSent * 100) / fileSize);
    }
            } 
            finally {
                info.completedAt = System.currentTimeMillis();
                ClientSession s = activeClients.get(user + "@" + exchange.getRemoteAddress().getAddress().getHostAddress());
                if (s != null) s.bytesTransferred += info.bytesTransferred;
                log(user + " downloaded " + name + " (" + formatSize(info.bytesTransferred) + ")");
            }
        }

        // ============================================================
        // UDP DISCOVERY BROADCAST  /  بث الاكتشاف عبر UDP
        // ============================================================
        private void udpBroadcastTick() {
            if (!running || udpSocket == null) return;
            try {
                JSONObject status = new JSONObject()
                        .put("ServerName", "FileTransferServer")
                        .put("ActiveConnections", activeClients.size())
                        .put("HttpPort", httpPort);
                byte[] data = status.toString().getBytes(StandardCharsets.UTF_8);

                // ─────────────────────────────────────────────
                // TODO-S7 — Send the discovery datagram
                // ─────────────────────────────────────────────
                // Send `data` to 255.255.255.255:udpPort via udpSocket.
                // Send `data` to the broadcast address 255.255.255.255
                // on port udpPort using udpSocket.
                //
                // What to figure out:
                //   - How to build a DatagramPacket targeting the broadcast address.
                //     (InetAddress.getByName("255.255.255.255"))
                DatagramPacket packet = new DatagramPacket(data, data.length, InetAddress.getByName("255.255.255.255"), udpPort);
                udpSocket.send(packet);

            } catch (Exception ex) { log("UDP broadcast error: " + ex.getMessage()); }
        }

        // ============================================================
        // WEBSOCKET SERVER  /  خادم WebSocket
        //
        // We use the Java-WebSocket library — extend WebSocketServer
        // and override its lifecycle methods. See ExamDashboard_Library.java
        // in your teaching materials for the full pattern.
        // نستخدم مكتبة Java-WebSocket — نُورِث WebSocketServer ونستبدل
        // دواله. راجع ExamDashboard_Library.java في مواد التدريس.
        // ============================================================
        private class DashboardWsServer extends WebSocketServer {
            DashboardWsServer(InetSocketAddress addr) { super(addr); }

            @Override
            public void onStart() {
                // ─────────────────────────────────────────────
                // TODO-S8 (a) — onStart: log that WS is listening
                // ─────────────────────────────────────────────
                // Goal: when the WS server has bound its port and is
                // listening, leave a startup line on the console / activity
                // log. The port is available via getPort().
                //
                // See the onStart override in ExamDashboard_Library.java —
                // a single line is enough.
                System.out.println(("WebSocket dashboard server started on port " + getPort()));
            }

            @Override
            public void onOpen(WebSocket conn, ClientHandshake handshake) {
                // ─────────────────────────────────────────────
                // TODO-S8 (b) — onOpen: send initial snapshot
                // ─────────────────────────────────────────────
                // When a dashboard connects, log the event and send it
                // FileServer.this.buildSnapshot().toString() via conn.send(...).
                System.out.println("New dashboard connected from " + conn.getRemoteSocketAddress());
                conn.send(FileServer.this.buildSnapshot().toString());
            }

            // ---- Provided stubs — leave alone unless you want to extend them.
            //      الدوال التالية مُجهَّزة ولا تحتاج تعديلاً.
            @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) {
                log("Dashboard disconnected");
            }
            @Override public void onMessage(WebSocket conn, String message) {
                /* dashboard never speaks */
            }
            @Override public void onError(WebSocket conn, Exception ex) {
                /* library logs errors itself */
            }
        }

        private void wsBroadcastTick() {
            if (!running || wsServer == null) return;
            try {
                String snapshot = buildSnapshot().toString();

                // ─────────────────────────────────────────────
                // TODO-S9 — Broadcast snapshot to all dashboards
                // ─────────────────────────────────────────────
                // One call: wsServer.broadcast(snapshot).
                // The library handles the iteration & dead-socket cleanup.
                wsServer.broadcast(snapshot);
            } catch (Exception ex) { log("WS push error: " + ex.getMessage()); }
        }

        // ─────────────────────────────────────────────────
        // Provided helper — format byte counts as human-readable text
        // دالة مساعدة جاهزة — تحويل البايتات إلى نص مقروء
        // ─────────────────────────────────────────────────
        private static String formatSize(long bytes) {
            if (bytes <= 0) return "0 B";
            String[] units = {"B", "KB", "MB", "GB", "TB"};
            int i = 0;
            double v = bytes;
            while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
            return (i == 0 || v >= 100) ? String.format("%.0f %s", v, units[i])
                                        : String.format("%.2f %s", v, units[i]);
        }

        // -----------------------------------------------------------
        // ─────────────────────────────────────────────────
        // Provided helper — track active clients
        // دالة مساعدة جاهزة — تتبّع العملاء النشطين
        // ─────────────────────────────────────────────────
        // Called from FilesHandler after a successful auth. Adds or
        // refreshes a session keyed by "username@ip", which gives one row
        // per logged-in user from a unique remote address. Sessions
        // idle for more than IDLE_MS are dropped from buildSnapshot()
        // automatically. Completed transfers linger for TRANSFER_LINGER_MS
        // so they stay visible in the dashboard for a moment.
        private static final long IDLE_MS            = 30L * 60 * 1000;  // 30 minutes
        private static final int  MAX_TRANSFERS      = 50;              // cap recent transfers
        private static final long MAX_UPLOAD_BYTES   = 100L * 1024 * 1024;  // 100 MB upload cap

        // Path traversal guard — resolves `name` against storagePath and
        // rejects anything outside the storage directory. Returns null if the
        // name escapes the directory (e.g. "../etc/passwd"), otherwise the
        // safe File handle.
        // حماية من Path Traversal: ترفض أي اسم ملف يحاول الخروج من مجلّد التخزين.
        private File safeFile(String name) {
            try {
                File base = storagePath.toFile().getCanonicalFile();
                File target = new File(base, name).getCanonicalFile();
                String basePath = base.getPath() + File.separator;
                if (!target.getPath().equals(base.getPath())
                        && !target.getPath().startsWith(basePath)) return null;
                return target;
            } catch (IOException e) { return null; }
        }

        public ClientSession touchClient(HttpExchange exchange, String username) {
            String ip = exchange.getRemoteAddress().getAddress().getHostAddress();
            String key = username + "@" + ip;                       // stable lookup key
            String displayId = username + " (" + ip + ")";          // shown on dashboard
            long now = System.currentTimeMillis();
            return activeClients.compute(key, (k, existing) -> {
                if (existing == null) {
                    ClientSession s = new ClientSession();
                    s.clientId = displayId;
                    s.username = username;
                    s.connectedAt = now;
                    s.lastSeen = now;
                    return s;
                }
                existing.lastSeen = now;
                return existing;
            });
        }

        // -----------------------------------------------------------
        public JSONObject buildSnapshot() {
            // Expire idle sessions before snapshotting.
            long cutoff = System.currentTimeMillis() - IDLE_MS;
            activeClients.entrySet().removeIf(e -> e.getValue().lastSeen < cutoff);

            // Cap activeTransfers to the most recent MAX_TRANSFERS entries.
            // Sort by startTimeMillis DESC, drop everything past the cap.
            if (activeTransfers.size() > MAX_TRANSFERS) {
                activeTransfers.entrySet().stream()
                        .sorted((a, b) -> Long.compare(
                                b.getValue().startTimeMillis,
                                a.getValue().startTimeMillis))
                        .skip(MAX_TRANSFERS)
                        .map(java.util.Map.Entry::getKey)
                        .forEach(activeTransfers::remove);
            }

            JSONArray clients = new JSONArray();
            for (ClientSession c : activeClients.values()) clients.put(c.toJson());

            JSONArray transfers = new JSONArray();
            // Newest first.
            java.util.List<FileTransferInfo> sortedTransfers = new java.util.ArrayList<>(activeTransfers.values());
            sortedTransfers.sort((a, b) -> Long.compare(b.startTimeMillis, a.startTimeMillis));
            for (FileTransferInfo t : sortedTransfers) transfers.put(t.toJson());

            JSONArray logs = new JSONArray();
            for (String l : activityLogs) logs.put(l);

            int fileCount;
            try { fileCount = (int) Files.list(storagePath).count(); }
            catch (Exception e) { fileCount = 0; }

            JSONObject stats = new JSONObject()
                    .put("UptimeMinutes", (int)((System.currentTimeMillis() - startedAt) / 60000))
                    .put("FileCount", fileCount);

            return new JSONObject()
                    .put("Stats", stats)
                    .put("Clients", clients)
                    .put("Transfers", transfers)
                    .put("Logs", logs);
        }
    }

    // ==============================================================
    // DATA MODELS  /  نماذج البيانات
    // ==============================================================
    public static class ClientSession {
        public String clientId;
        public String username;
        public long   connectedAt = System.currentTimeMillis();
        public long   lastSeen    = System.currentTimeMillis();
        public long   bytesTransferred;

        public JSONObject toJson() {
            return new JSONObject()
                    .put("ClientId", clientId == null ? "" : clientId)
                    .put("Username", username == null ? "" : username)
                    .put("ConnectedSince", new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss").format(new Date(connectedAt)))
                    .put("BytesTransferred", bytesTransferred);
        }
    }

    public static class FileTransferInfo {
        public String fileName;
        public String username;
        public String direction;          // "Upload" or "Download"
        public int    progress;
        public long   bytesTransferred;
        public long   startTimeMillis = System.currentTimeMillis();
        public long   completedAt;        // 0 while in progress; timestamp when finished

        public double speedKBps() {
            double seconds = (System.currentTimeMillis() - startTimeMillis) / 1000.0;
            return seconds > 0 ? (bytesTransferred / 1024.0) / seconds : 0.0;
        }

        public JSONObject toJson() {
            return new JSONObject()
                    .put("FileName",          fileName == null ? "" : fileName)
                    .put("Username",          username == null ? "" : username)
                    .put("Direction",         direction == null ? "" : direction)
                    .put("Progress",          progress)
                    .put("BytesTransferred",  bytesTransferred)
                    .put("Status",            completedAt > 0 ? "Completed" : "In Progress")
                    .put("TransferSpeedKBps", Math.round(speedKBps() * 100.0) / 100.0);
        }
    }
}