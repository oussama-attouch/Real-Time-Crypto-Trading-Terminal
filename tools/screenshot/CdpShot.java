import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Screenshot via the Chrome DevTools Protocol.
 *
 * <p>`chrome --screenshot --virtual-time-budget` cannot be used against this app: virtual
 * time never expires while a WebSocket is open, so the process hangs forever. CDP lets us
 * navigate, wait a real number of seconds, and capture on demand.
 */
public final class CdpShot {

    private static final StringBuilder BUFFER = new StringBuilder();
    private static final CountDownLatch GOT_SHOT = new CountDownLatch(1);
    private static volatile Path outputPath;
    private static volatile String failure;

    public static void main(String[] args) throws Exception {
        String pageUrl = args[0];
        outputPath = Path.of(args[1]);
        int waitSeconds = Integer.parseInt(args[2]);
        int port = 9333;   // 9222 is taken by a Lenovo Vantage widget on this machine

        Process chrome = launchChrome(pageUrl, port);

        try {
            String wsUrl = awaitDevToolsTarget(port, 40);
            if (wsUrl == null) {
                throw new IllegalStateException("no DevTools target appeared on port " + port);
            }
            System.out.println("devtools target: " + wsUrl);

            HttpClient http = HttpClient.newHttpClient();
            WebSocket ws = http.newWebSocketBuilder()
                    .buildAsync(URI.create(wsUrl), new SocketListener())
                    .get(20, TimeUnit.SECONDS);

            System.out.println("letting the page stream for " + waitSeconds + "s ...");

            // Prime the domain: some Chrome builds ignore Page.captureScreenshot until the
            // domain has been enabled on this session.
            ws.sendText("{\"id\":1,\"method\":\"Page.enable\"}", true).get(10, TimeUnit.SECONDS);
            ws.sendText("{\"id\":2,\"method\":\"Emulation.setDeviceMetricsOverride\","
                    + "\"params\":{\"width\":1920,\"height\":1080,\"deviceScaleFactor\":1,"
                    + "\"mobile\":false}}", true).get(10, TimeUnit.SECONDS);

            // A headless page reports visible:false, and an invisible page produces no
            // frames at all (screencastVisibilityChanged). Bringing it to front flips it.
            ws.sendText("{\"id\":6,\"method\":\"Page.bringToFront\"}", true).get(10, TimeUnit.SECONDS);

            TimeUnit.SECONDS.sleep(waitSeconds);

            // Page.captureScreenshot never answers on this Chrome build (headless produces
            // no compositor surface to grab). startScreencast asks the compositor to push
            // frames instead, and the first frame it emits is our screenshot.
            String probe = "JSON.stringify({ready:document.readyState,"
                    + "rootLen:(document.getElementById('root')||{}).innerHTML ? document.getElementById('root').innerHTML.length : -1,"
                    + "canvas:document.querySelectorAll('canvas').length,"
                    + "bg:getComputedStyle(document.body).backgroundColor,"
                    + "title:document.title})";
            ws.sendText("{\"id\":9,\"method\":\"Runtime.evaluate\",\"params\":{\"expression\":"
                    + "\"" + probe.replace("\"", "\\\"") + "\",\"returnByValue\":true}}", true)
                    .get(20, TimeUnit.SECONDS);
            TimeUnit.SECONDS.sleep(3);
            ws.sendText("{\"id\":7,\"method\":\"Page.captureScreenshot\","
                    + "\"params\":{\"format\":\"png\",\"captureBeyondViewport\":false}}", true)
                    .get(20, TimeUnit.SECONDS);
            boolean ok = GOT_SHOT.await(10, TimeUnit.SECONDS);

            if (!ok) {
                System.out.println("captureScreenshot silent; falling back to screencast");
                ws.sendText("{\"id\":8,\"method\":\"Page.startScreencast\","
                        + "\"params\":{\"format\":\"png\",\"maxWidth\":1536,\"maxHeight\":900,"
                        + "\"everyNthFrame\":1}}", true).get(20, TimeUnit.SECONDS);
                ok = GOT_SHOT.await(25, TimeUnit.SECONDS);
            }
            if (!ok) {
                throw new IllegalStateException("screenshot reply timed out");
            }
            if (failure != null) {
                throw new IllegalStateException(failure);
            }
            long size = Files.size(outputPath);
            System.out.println("wrote " + outputPath + " (" + size / 1024 + " KB)");
            ws.abort();
        } finally {
            chrome.destroyForcibly();
        }
    }

    private static Process launchChrome(String pageUrl, int port) throws Exception {
        String chrome = "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe";
        Path profile = Path.of(System.getProperty("java.io.tmpdir"), "cdp-profile-" + System.nanoTime());
        ProcessBuilder pb = new ProcessBuilder(
                chrome,
                "--headless=new",
                "--disable-gpu",
                "--hide-scrollbars",
                "--force-device-scale-factor=1",
                "--window-size=1536,900", "--window-position=0,0",
                "--disable-extensions",
                "--no-first-run",
                "--user-data-dir=" + profile,
                "--remote-debugging-port=" + port,
                pageUrl);
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.DISCARD); // chatty: TF/GPU warnings
        Process p = pb.start();
        System.out.println("chrome pid " + p.pid());
        return p;
    }

    /** Polls /json/list until a page target exposes its debugger URL. */
    private static String awaitDevToolsTarget(int port, int attempts) throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        Pattern wsPattern = Pattern.compile("ws://[^\"]+/devtools/page/[A-Za-z0-9]+");
        for (int i = 0; i < attempts; i++) {
            try {
                HttpResponse<String> res = http.send(
                        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/json/list"))
                                .GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                
                String body = res.body();
                if (!body.contains("localhost:5173")) { TimeUnit.MILLISECONDS.sleep(500); continue; }
                Matcher m = wsPattern.matcher(body);
                if (m.find()) {
                    return m.group();
                }
            } catch (Exception ignored) {
                // devtools port not listening yet
            }
            TimeUnit.MILLISECONDS.sleep(500);
        }
        return null;
    }

    private static final class SocketListener implements WebSocket.Listener {
        @Override
        public void onOpen(WebSocket ws) {
            ws.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
            BUFFER.append(data);
            if (last) {
                String msg = BUFFER.toString();
                BUFFER.setLength(0);
                String head = msg.length() > 400 ? msg.substring(0, 400) : msg;
                System.out.println("<- " + msg.length() + " chars: " + head.replace('\n', ' '));
                handle(msg);
            }
            ws.request(1);
            return null;
        }

        @Override
        public void onError(WebSocket ws, Throwable error) {
            failure = error.toString();
            GOT_SHOT.countDown();
        }

        @Override
        public CompletionStage<?> onClose(WebSocket ws, int statusCode, String reason) {
            failure = "socket closed: " + statusCode + " " + reason;
            GOT_SHOT.countDown();
            return null;
        }
    }

    private static void handle(String message) {
        if (message.contains("\"error\"")) {
            failure = message.length() > 300 ? message.substring(0, 300) : message;
            GOT_SHOT.countDown();
            return;
        }
        int marker = message.indexOf("\"data\":\"");
        if (marker < 0) {
            return; // an event, not our reply
        }
        int start = marker + 8;
        int end = message.indexOf('"', start);
        if (end <= start) {
            failure = "malformed screenshot reply";
            GOT_SHOT.countDown();
            return;
        }
        try {
            byte[] png = Base64.getDecoder().decode(message.substring(start, end));
            Files.createDirectories(outputPath.getParent());
            Files.write(outputPath, png);
        } catch (Exception ex) {
            failure = "decode/write failed: " + ex;
        }
        GOT_SHOT.countDown();
    }
}
