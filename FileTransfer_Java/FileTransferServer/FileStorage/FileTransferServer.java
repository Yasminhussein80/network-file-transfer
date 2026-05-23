// FILE TRANSFER SERVER - FINAL CODE / الكود النهائي للخادم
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
        // [cite: 227, 229]
        FileServer server = new FileServer(); 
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

        public final Path storagePath = Paths.get(System.getProperty("user.dir"), "FileStorage");

        // -- Servers / الخوادم ---------------------------------------
        private HttpServer       httpServer;
        private DashboardWsServer wsServer;
        private DatagramSocket   udpSocket;

        // -- Shared state / الحالة المشتركة --------------------------
        public final Map<String, String> users = new ConcurrentHashMap<>();

        public final Map<String, ClientSession>    activeClients   = new ConcurrentHashMap<>();
        public final Map<String, FileTransferInfo> activeTransfers = new ConcurrentHashMap<>();
        private final Deque<String> activityLogs = new ConcurrentLinkedDeque<>();

        private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2,
                r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
        private ExecutorService httpExecutor;
        private final long startedAt = System.currentTimeMillis();
        private volatile boolean running;

        public FileServer() {
    this(9090, 8081, 8889);
}

        public FileServer(int httpPort, int wsPort, int udpPort) {
            this.httpPort = httpPort;
            this.wsPort   = wsPort;
            this.udpPort  = udpPort;

            // ─────────────────────────────────────────────────
            // TODO-S2 — Seed users + create storage directory
            // ─────────────────────────────────────────────────
            // [cite: 235, 236, 238]
            users.put("user1", hashPassword("password1"));
            users.put("user2", hashPassword("password2"));
            
            try { 
                Files.createDirectories(storagePath); 
            } catch (IOException e) { 
                throw new RuntimeException("Could not create storage directory", e); 
            }
        }

        public void start() throws IOException {
            running = true;
            
            httpServer = HttpServer.create(new InetSocketAddress(httpPort), 0);
            httpServer.createContext("/",        new RootHandler());
            httpServer.createContext("/api/files", new FilesHandler());
            httpServer.createContext("/api/logout", new LogoutHandler());
            httpExecutor = Executors.newCachedThreadPool(
                    r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
            httpServer.setExecutor(httpExecutor);
            httpServer.start();

            wsServer = new DashboardWsServer(new InetSocketAddress(wsPort));
            wsServer.setReuseAddr(true);
            wsServer.start();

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

        public void log(String msg) {
            String ts = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
            activityLogs.addFirst(ts + " - " + msg);
            while (activityLogs.size() > 50) activityLogs.pollLast();
        }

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
            // ─────────────────────────────────────────────────
            // [cite: 244, 246, 248, 251, 252]
            String authHeader = exchange.getRequestHeaders().getFirst("Authorization");
            if (authHeader == null || !authHeader.startsWith("Basic ")) return null;

            try {
                String base64Credentials = authHeader.substring(6);
                byte[] decoded = Base64.getDecoder().decode(base64Credentials);
                String credentials = new String(decoded, StandardCharsets.UTF_8);
                String[] values = credentials.split(":", 2);

                if (values.length == 2) {
                    String username = values[0];
                    String password = values[1];
                    if (hashPassword(password).equals(users.get(username))) {
                        return username;
                    }
                }
            } catch (Exception e) { return null; }
            return null;
        }

        private void send401(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"FileTransfer\"");
            byte[] body = "Unauthorized".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(401, body.length);
            try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
        }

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
                } finally { exchange.close(); }
            }
        }

        private class FilesHandler implements HttpHandler {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                try {
                    String user = checkBasicAuth(exchange);
                    if (user == null) { send401(exchange); return; }

                    touchClient(exchange, user);

                    String method = exchange.getRequestMethod();
                    String path   = exchange.getRequestURI().getPath();

                    if ("GET".equals(method) && "/api/files".equals(path)) {
                        handleListFiles(exchange, user);
                        return;
                    }
                    if (path.startsWith("/api/files/")) {
                        String name = path.substring("/api/files/".length());
                        if      ("POST".equals(method)) { handleUploadFile(exchange, user, name); return; }
                        else if ("GET" .equals(method)) { handleDownloadFile(exchange, user, name); return; }
                    }
                    byte[] body = "Not found".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(404, body.length);
                    try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
                } catch (Exception ex) {
                    log("Route error: " + ex.getMessage());
                } finally { exchange.close(); }
            }
        }

        // ============================================================
        // GET /api/files  →  list file metadata
        // ============================================================
        private void handleListFiles(HttpExchange exchange, String user) throws IOException {
            // ─────────────────────────────────────────────────
            // TODO-S4 — GET /api/files (list files as JSON)
            // ─────────────────────────────────────────────────
            // [cite: 258, 260, 261, 262, 263, 264, 265]
            File[] files = storagePath.toFile().listFiles();
            JSONArray array = new JSONArray();
            if (files != null) {
                for (File f : files) {
                    JSONObject obj = new JSONObject();
                    obj.put("Name", f.getName());
                    obj.put("Size", f.length());
                    obj.put("LastModified", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(f.lastModified())));
                    array.put(obj);
                }
            }

            byte[] body = array.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) { out.write(body); }

            log(user + " listed files");
        }

        // ============================================================
        // POST /api/files/{name}  →  upload (request body = file bytes)
        // ============================================================
        private void handleUploadFile(HttpExchange exchange, String user, String name) throws IOException {
            String transferId = UUID.randomUUID().toString();
            FileTransferInfo info = new FileTransferInfo();
            info.fileName = name; info.username = user; info.direction = "Upload";
            activeTransfers.put(transferId, info);

            File safeUploadFile = safeFile(name);
            String lenHdr = exchange.getRequestHeaders().getFirst("Content-Length");
            long expected = (lenHdr != null) ? Long.parseLong(lenHdr) : -1;

            int reject = 0;
            if (safeUploadFile == null)              reject = 400;
            else if (lenHdr == null)                 reject = 411;
            else if (expected < 0 || expected > MAX_UPLOAD_BYTES) reject = 413;
            
            if (reject != 0) {
                activeTransfers.remove(transferId);
                try { exchange.sendResponseHeaders(reject, -1); }
                finally { exchange.close(); }
                return;
            }

            try (InputStream in = exchange.getRequestBody();
                 FileOutputStream fos = new FileOutputStream(safeUploadFile)) {
                // ─────────────────────────────────────────────
                // TODO-S5 — POST /api/files/{name} (upload)
                // ─────────────────────────────────────────────
                // [cite: 275, 283, 285, 286, 287, 288, 289, 291]
                byte[] buffer = new byte[65536];
                int bytesRead;
                long totalRead = 0;
                while (totalRead < expected && (bytesRead = in.read(buffer, 0, (int)Math.min(buffer.length, expected - totalRead))) != -1) {
                    fos.write(buffer, 0, bytesRead);
                    totalRead += bytesRead;
                    info.bytesTransferred = totalRead;
                    info.progress = (int) ((totalRead * 100) / expected);
                }
                exchange.sendResponseHeaders(201, -1);
            } finally {
                info.completedAt = System.currentTimeMillis();
                ClientSession s = activeClients.get(user + "@" + exchange.getRemoteAddress().getAddress().getHostAddress());
                if (s != null) s.bytesTransferred += info.bytesTransferred;
                log(user + " uploaded " + name + " (" + formatSize(info.bytesTransferred) + ")");
            }
        }

        // ============================================================
        // GET /api/files/{name}  →  download (response body = file bytes)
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

            // ─────────────────────────────────────────────
            // TODO-S6 — GET /api/files/{name} (download)
            // ─────────────────────────────────────────────
            // [cite: 299, 302, 305, 307, 310, 312, 313]
            exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, file.length());
            
            try (FileInputStream fis = new FileInputStream(file);
                 OutputStream out = exchange.getResponseBody()) {
                byte[] buffer = new byte[65536];
                int bytesRead;
                long totalSent = 0;
                while ((bytesRead = fis.read(buffer)) != -1) {
                    out.write(buffer, 0, bytesRead);
                    totalSent += bytesRead;
                    info.bytesTransferred = totalSent;
                    info.progress = (int) ((totalSent * 100) / file.length());
                }
            } finally {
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
                // [cite: 323, 326]
                InetAddress addr = InetAddress.getByName("255.255.255.255");
                udpSocket.send(new DatagramPacket(data, data.length, addr, udpPort));

            } catch (Exception ex) { log("UDP broadcast error: " + ex.getMessage()); }
        }

        // ============================================================
        // WEBSOCKET SERVER  /  خادم WebSocket
        // ============================================================
        private class DashboardWsServer extends WebSocketServer {
            DashboardWsServer(InetSocketAddress addr) { super(addr); }

            @Override
            public void onStart() {
                // ─────────────────────────────────────────────
                // TODO-S8 (a) — onStart: log that WS is listening
                // ─────────────────────────────────────────────
                // [cite: 334]
                System.out.println("[WS] Listening on port " + getPort());
            }

            @Override
            public void onOpen(WebSocket conn, ClientHandshake handshake) {
                // ─────────────────────────────────────────────
                // TODO-S8 (b) — onOpen: send initial snapshot
                // ─────────────────────────────────────────────
                // [cite: 336, 337, 338]
                log("Dashboard connected: " + conn.getRemoteSocketAddress());
                try {
                    String snapshot = FileServer.this.buildSnapshot().toString();
                    conn.send(snapshot);
                } catch (Exception ignored) {}
            }

            @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) {
                log("Dashboard disconnected");
            }
            @Override public void onMessage(WebSocket conn, String message) {}
            @Override public void onError(WebSocket conn, Exception ex) {}
        }

        private void wsBroadcastTick() {
            if (!running || wsServer == null) return;
            try {
                String snapshot = buildSnapshot().toString();

                // ─────────────────────────────────────────────
                // TODO-S9 — Broadcast snapshot to all dashboards
                // ─────────────────────────────────────────────
                // [cite: 355]
                wsServer.broadcast(snapshot);

            } catch (Exception ex) { log("WS push error: " + ex.getMessage()); }
        }

        private static String formatSize(long bytes) {
            if (bytes <= 0) return "0 B";
            String[] units = {"B", "KB", "MB", "GB", "TB"};
            int i = 0;
            double v = bytes;
            while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
            return (i == 0 || v >= 100) ? String.format("%.0f %s", v, units[i])
                                        : String.format("%.2f %s", v, units[i]);
        }

        private static final long IDLE_MS            = 30L * 60 * 1000;
        private static final int  MAX_TRANSFERS      = 50;
        private static final long MAX_UPLOAD_BYTES   = 100L * 1024 * 1024;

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
            String key = username + "@" + ip;
            String displayId = username + " (" + ip + ")";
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

        public JSONObject buildSnapshot() {
            long cutoff = System.currentTimeMillis() - IDLE_MS;
            activeClients.entrySet().removeIf(e -> e.getValue().lastSeen < cutoff);

            if (activeTransfers.size() > MAX_TRANSFERS) {
                activeTransfers.entrySet().stream()
                        .sorted((a, b) -> Long.compare(b.getValue().startTimeMillis, a.getValue().startTimeMillis))
                        .skip(MAX_TRANSFERS)
                        .map(java.util.Map.Entry::getKey)
                        .forEach(activeTransfers::remove);
            }

            JSONArray clients = new JSONArray();
            for (ClientSession c : activeClients.values()) clients.put(c.toJson());

            JSONArray transfers = new JSONArray();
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
        public String direction;
        public int    progress;
        public long   bytesTransferred;
        public long   startTimeMillis = System.currentTimeMillis();
        public long   completedAt;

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