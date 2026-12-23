import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalTime;

/**
 * A stand-in Schema Registry that sends each response's headers one byte every 500ms for a while,
 * then answers. No single read waits long, so only an overall deadline ends the request. WireMock
 * can't do this: it trickles bodies, not headers, and its proxy waits for the whole upstream answer.
 *
 * <p>Run with {@code java TrickleHeaders.java [port] [seconds] [all]} (defaults 26642 and 60).
 * The status check ({@code /schemas/types}) is answered at once unless {@code all} is given, since
 * the sidecar doesn't list the registry until that check succeeds.
 */
public class TrickleHeaders {

  public static void main(String[] args) throws IOException {
    var port = args.length > 0 ? Integer.parseInt(args[0]) : 26642;
    var trickle = Duration.ofSeconds(args.length > 1 ? Long.parseLong(args[1]) : 60);
    var trickleStatusCheck = args.length > 2 && args[2].equals("all");
    try (var server = new ServerSocket(port, 50, InetAddress.getLoopbackAddress())) {
      System.out.printf("Trickling headers for %ss on http://localhost:%d%n", trickle.toSeconds(), port);
      while (true) {
        var client = server.accept();
        Thread.ofVirtual().start(() -> answer(client, trickle, trickleStatusCheck));
      }
    }
  }

  private static void answer(Socket client, Duration trickle, boolean trickleStatusCheck) {
    try (client) {
      var in = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.US_ASCII));
      var requestLine = in.readLine();
      if (requestLine == null) {
        return;
      }
      // skip the request headers; the requests this answers have no body
      for (var line = in.readLine(); line != null && !line.isEmpty(); line = in.readLine()) {
      }
      var path = requestLine.split(" ")[1];
      var statusCheck = path.startsWith("/schemas/types");
      var wait = statusCheck && !trickleStatusCheck ? Duration.ZERO : trickle;
      if (!wait.isZero()) {
        System.out.printf("%s %s: trickling headers%n", LocalTime.now(), requestLine);
      }
      var out = client.getOutputStream();
      out.write("HTTP/1.1 200 OK\r\nX-Trickle: ".getBytes(StandardCharsets.US_ASCII));
      out.flush();
      var end = System.nanoTime() + wait.toNanos();
      while (System.nanoTime() < end) {
        Thread.sleep(500);
        out.write('a');
        out.flush();
      }
      var body = statusCheck ? "[\"AVRO\",\"JSON\",\"PROTOBUF\"]" : "[]";
      out.write((
          "\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: "
              + body.length() + "\r\nConnection: close\r\n\r\n" + body
      ).getBytes(StandardCharsets.US_ASCII));
      out.flush();
      System.out.printf("%s %s: answered%n", LocalTime.now(), requestLine);
    } catch (IOException e) {
      System.out.printf("%s client went away: %s%n", LocalTime.now(), e.getMessage());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
