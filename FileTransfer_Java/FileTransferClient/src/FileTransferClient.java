// FILE TRANSFER CLIENT - STARTER CODE  /  الكود البدئي للعميل
// =================================================================
// Search for "TODO-C" markers / ابحث عن العلامات "TODO-C".
//
// Compile:
//   javac -encoding UTF-8 -cp "lib/*" -d bin src/FileTransferClient.java
// Run / للتشغيل:
//   java -cp "bin;lib/*" FileTransferClient    (Windows)
//   java -cp "bin:lib/*" FileTransferClient    (Linux / Mac)
//
// Required jars in lib/ / المكتبات المطلوبة:
//   json-20231013.jar  (the same jar used by the server)

import org.json.JSONArray;
import org.json.JSONObject;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Enumeration;
import java.util.Scanner;

public class FileTransferClient {

    // ─────────────────────────────────────────────────────
    // Safe stdin read — returns null on EOF so the caller can exit
    // gracefully instead of crashing with NoSuchElementException.
    // ─────────────────────────────────────────────────────
    private static String prompt(Scanner sc, String question) {
        System.out.print(question);
        try {
            if (!sc.hasNextLine()) return null;
            return sc.nextLine();
        } catch (Exception e) {
            return null;
        }
    }

    // ─────────────────────────────────────────────────────
    // Read a password without echoing it to the terminal.
    // قراءة كلمة المرور بدون إظهار الحروف على الشاشة.
    // ─────────────────────────────────────────────────────
    // Returns the password as char[] so it can be wiped from memory after
    // building the Authorization header. Falls back to visible read inside an IDE.

    private static char[] promptPassword(Scanner sc, String question) {
        java.io.Console c = System.console();
        if (c != null) {
            char[] pw = c.readPassword("%s", question);
            return pw == null ? new char[0] : pw;
        }
        // No Console: IDE or piped input — fall back to visible read.
        String s = prompt(sc, question);
        return s == null ? null : s.toCharArray();
    }


    public static void main(String[] args) throws Exception {
        System.out.println("File Transfer Client");
        System.out.println("=========================================");

        Scanner sc = new Scanner(System.in);

        ServerInfo server = discoverServer(5);

        if (server != null && isLocalAddress(server.host)) {
            // Self-discovery: rewrite to loopback so the connection bypasses
            // Windows Firewall on single-machine setups.
            // اكتشاف ذاتي: تحويل العنوان إلى loopback لتجاوز جدار حماية Windows.
            System.out.println("(server is on this machine — using localhost)");
            server = new ServerInfo("localhost", server.httpPort);
        } else if (server == null) {
            System.out.println("No server found. Enter manually:");
            String host = prompt(sc, "Server host: ");
            String portStr = prompt(sc, "HTTP Port:   ");
            if (host == null || portStr == null) { System.out.println("Aborted."); return; }
            int port;
            try { port = Integer.parseInt(portStr.trim()); }
            catch (NumberFormatException e) { System.out.println("Invalid port"); return; }
            server = new ServerInfo(host, port);
        }

        System.out.println("Using http://" + server.host + ":" + server.httpPort);
        String user = prompt(sc, "Username: ");
        char[] pass = promptPassword(sc, "Password: ");
        if (user == null || pass == null) { System.out.println("Aborted."); return; }

        FileClient client = new FileClient(server.host, server.httpPort, user, pass);

        boolean exit = false;
        while (!exit) {
            System.out.println("\nCommands:");
            System.out.println("  1. List files");
            System.out.println("  2. Upload");
            System.out.println("  3. Download");
            System.out.println("  4. Logout & Exit");
            String choice = prompt(sc, "\n> ");
            if (choice == null) { exit = true; break; }
            switch (choice.trim()) {
                case "1":
                    client.listFiles();
                    break;
                case "2": {
                    String upPath = prompt(sc, "File path to upload: ");
                    if (upPath != null && !upPath.isEmpty()) client.uploadFile(upPath);
                    break;
                }
                case "3": {
                    String name = prompt(sc, "Filename to download: ");
                    if (name != null && !name.isEmpty()) {
                        // Save with the original filename in the current directory.
                        client.downloadFile(name, name);
                    }
                    break;
                }
                case "4":
                    client.logout();
                    exit = true;
                    break;
                default:
                    System.out.println("Invalid choice");
            }
        }
    }

    // -------------------------------------------------------------
    // UDP DISCOVERY  /  اكتشاف الخادم عبر UDP
    // -------------------------------------------------------------
    public static ServerInfo discoverServer(int timeoutSeconds) {
    System.out.println("Searching for server on UDP 8889...");
      // ─────────────────────────────────────────────────────
        // TODO-C1 — UDP discovery (listen on port 8889)
        // ─────────────────────────────────────────────────────
        // Open a DatagramSocket on 8889, set a timeout of
        // timeoutSeconds*1000 ms, receive one packet, parse the JSON,
        // return a ServerInfo {senderIp, httpPort}. Null on timeout.
    try (DatagramSocket socket = new DatagramSocket(8889)) {
        socket.setSoTimeout(timeoutSeconds * 1000);
        byte[] buffer = new byte[1024];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        
        socket.receive(packet);
        
        String jsonStr = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
        JSONObject json = new JSONObject(jsonStr);
        
        String senderIp = packet.getAddress().getHostAddress();
        int httpPort = json.getInt("HttpPort");
        
        System.out.println("Server found: " + senderIp + ":" + httpPort);
        return new ServerInfo(senderIp, httpPort);
        
    } catch (SocketTimeoutException e) {
        System.out.println("Discovery timed out.");
    } catch (Exception e) {
        System.err.println("Discovery error: " + e.getMessage());
    }
    return null;
}

    // ─────────────────────────────────────────────────────
    // Provided helper — detect self-discovery
    // دالة مساعدة جاهزة — كشف اكتشاف الجهاز لنفسه
    // ─────────────────────────────────────────────────────
    // Returns true if `host` is one of this machine's own IPs (or loopback).
    // Used by main() to silently rewrite a self-discovered network IP to
    // "localhost", so the connection uses the loopback interface and is
    // not blocked by Windows Firewall on single-machine setups.
    public static boolean isLocalAddress(String host) {
        try {
            InetAddress target = InetAddress.getByName(host);
            // Loopback (127.x.x.x) is always local.
            if (target.isLoopbackAddress()) return true;
            // Wildcard 0.0.0.0 is local by definition.
            if (target.isAnyLocalAddress()) return true;
            // JDK convenience API: returns the interface bound to this IP,
            // or null if the IP is not on this machine.
            return NetworkInterface.getByInetAddress(target) != null;
        } catch (Exception e) {
            System.err.println("isLocalAddress check failed: " + e.getMessage());
            return false;
        }
    }

    // -------------------------------------------------------------
    public static class FileClient {
        private final String baseUrl;
        private final String authHeader;

        public FileClient(String host, int port, String user, char[] pass) {
            this.baseUrl = "http://" + host + ":" + port;
            // Build "user:pass" without an intermediate String for the password.
            char[] joined = new char[user.length() + 1 + pass.length];
            user.getChars(0, user.length(), joined, 0);
            joined[user.length()] = ':';
            System.arraycopy(pass, 0, joined, user.length() + 1, pass.length);
            byte[] bytes = new String(joined).getBytes(StandardCharsets.UTF_8);
            this.authHeader = "Basic " + Base64.getEncoder().encodeToString(bytes);
            // Best-effort wipe — the JVM may have already copied the bytes elsewhere,
            // but we shouldn't be the ones leaving a plaintext copy lying around.
            java.util.Arrays.fill(joined, '\0');
            java.util.Arrays.fill(bytes,  (byte) 0);
            java.util.Arrays.fill(pass,   '\0');
        }

        // Helper: pre-configure an HttpURLConnection with our Basic Auth header.
        // مساعد: يضبط ترويسة المصادقة على كائن HttpURLConnection.
        private HttpURLConnection openConnection(String path) throws IOException {
            HttpURLConnection conn = (HttpURLConnection) new URL(baseUrl + path).openConnection();
            conn.setRequestProperty("Authorization", authHeader);
            return conn;
        }

        // ----- GET /api/files
        public void listFiles() throws IOException {
            // ─────────────────────────────────────────────────
            // TODO-C2 — GET /api/files (list files)
            // ─────────────────────────────────────────────────
            // Open a connection via openConnection("/api/files"), check
            // the response code (handle 401), parse the JSON array, and
            // print a Name / Size / LastModified table.
            HttpURLConnection conn = openConnection("/api/files");
    int status = conn.getResponseCode();
    if (status == 401) { System.out.println("Error: Invalid credentials (401)"); return; }
    
    try (InputStream is = conn.getInputStream();
        BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
        
        StringBuilder response = new StringBuilder();
        String line;
        while ((line = reader.readLine()) != null) response.append(line);
        
        JSONArray files = new JSONArray(response.toString());
        System.out.printf("%-25s | %-10s | %-20s\n", "Name", "Size", "Last Modified");
        System.out.println("------------------------------------------------------------------");
        for (int i = 0; i < files.length(); i++) {
            JSONObject f = files.getJSONObject(i);
            System.out.printf("%-25s | %-10d | %-20s\n", 
                f.getString("name"), f.getLong("size"), f.getString("lastModified"));
        }
    }
        }

        // ----- POST /api/files/{name}
        public void uploadFile(String filePath) throws IOException {
            File file = new File(filePath);
            if (!file.exists()) { System.out.println("File not found"); return; }
            // ─────────────────────────────────────────────────
            // TODO-C3 — POST /api/files/{name} (upload)
            // ─────────────────────────────────────────────────
            // POST the file as the request body. Use setDoOutput(true),
            // setRequestMethod("POST"), and setFixedLengthStreamingMode
            // (= file.length()) so the body streams without buffering.
            // Stream in 64 KB chunks. Success = response code 201.

            HttpURLConnection conn = openConnection("/api/files/" + file.getName());
            conn.setDoOutput(true);
            conn.setRequestMethod("POST");
            conn.setFixedLengthStreamingMode(file.length()); // يمنع تخزين الملف في الرامات

            try (OutputStream out = conn.getOutputStream();
            FileInputStream fis = new FileInputStream(file)) {
                
                byte[] buffer = new byte[65536]; // 64 KB
                int bytesRead;
                long totalSent = 0;
                while ((bytesRead = fis.read(buffer)) != -1) {
                    out.write(buffer, 0, bytesRead);
                    totalSent += bytesRead;
                    System.out.print("\rUploading: " + (totalSent * 100 / file.length()) + "%");
                }
                System.out.println("\nUpload complete. Server replied: " + conn.getResponseCode());
            }
        }

        // ----- GET /api/files/{name}
        public void downloadFile(String name, String destinationPath) throws IOException {
            // ─────────────────────────────────────────────────
            // TODO-C4 — GET /api/files/{name} (download)
            // ─────────────────────────────────────────────────
            // Check the response code (handle 401, 404), then stream the
            // body to a FileOutputStream at destinationPath in 64 KB
            // chunks. Use getContentLengthLong() for progress display.
            HttpURLConnection conn = openConnection("/api/files/" + name);
            int status = conn.getResponseCode();
            if (status != 200) {
                System.out.println("Download failed. Status: " + status);
                return;
            }

            long fileSize = conn.getContentLengthLong();
            try (InputStream in = conn.getInputStream();
                FileOutputStream fos = new FileOutputStream(destinationPath)) {
                
                byte[] buffer = new byte[65536]; // 64 KB
                int bytesRead;
                long totalReceived = 0;
                while ((bytesRead = in.read(buffer)) != -1) {
                    fos.write(buffer, 0, bytesRead);
                    totalReceived += bytesRead;
                    if (fileSize > 0) {
                        System.out.print("\rDownloading: " + (totalReceived * 100 / fileSize) + "%");
                    }
                }
                System.out.println("\nDownload complete: " + destinationPath);
            }
        }
        // ----- POST /api/logout
        public void logout() {
            try {
                HttpURLConnection conn = openConnection("/api/logout");
                conn.setRequestMethod("POST");
                conn.setRequestProperty("Content-Length", "0");
                int status = conn.getResponseCode();
                if (status == 204 || status == 200) System.out.println("Logged out.");
                else                                System.out.println("Logout returned: " + status);
            } catch (Exception e) {
                System.out.println("Logout error: " + e.getMessage());
            }
        }
    }

    public static class ServerInfo {
        public final String host;
        public final int    httpPort;
        public ServerInfo(String host, int httpPort) { this.host = host; this.httpPort = httpPort; }
    }
}
