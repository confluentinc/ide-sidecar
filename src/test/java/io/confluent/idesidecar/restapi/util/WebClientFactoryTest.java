package io.confluent.idesidecar.restapi.util;


import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.junit.Assert.assertSame;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.matching.UrlPattern;
import io.confluent.idesidecar.restapi.application.SidecarInfo;
import io.confluent.idesidecar.restapi.auth.CCloudOAuthConfig;
import io.confluent.idesidecar.restapi.testutil.FakeSideCarProfile;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.ext.web.client.WebClient;
import jakarta.inject.Inject;
import java.time.Duration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@QuarkusTest
@TestProfile(FakeSideCarProfile.class)
public class WebClientFactoryTest {

  @Inject
  WebClientFactory webClientFactory;
  @Inject
  SidecarInfo sidecarInfo;

  WireMock wireMock;
  WireMockServer wireMockServer;

  @BeforeEach
  public void setup() {
    wireMockServer = new WireMockServer(options().dynamicPort());
    wireMockServer.start();
    WireMock.configureFor("localhost", wireMockServer.port());
  }

  @Test
  void getDefaultWebClientOptionsSetsIdleTimeout() {
    var options = webClientFactory.getDefaultWebClientOptions();

    assertEquals(
        WebClientFactory.WEBCLIENT_IDLE_TIMEOUT_SECONDS.toSeconds(),
        options.getIdleTimeout()
    );
    // a backstop: it must never cut off a request before that request's own timeout
    assertTrue(
        options.getIdleTimeout() > WebClientFactory.WEBCLIENT_REQUEST_TIMEOUT_SECONDS.toSeconds()
    );
    assertTrue(
        options.getIdleTimeout()
            > WebClientFactory.WEBCLIENT_CCLOUD_CONSUME_TIMEOUT_SECONDS.toSeconds()
    );
    assertTrue(
        options.getIdleTimeout()
            > WebClientFactory.WEBCLIENT_CCLOUD_FLINK_TIMEOUT_SECONDS.toSeconds()
    );
    // the refresh-token exchange waits until the refresh deadline
    assertTrue(options.getIdleTimeout() > CCloudOAuthConfig.TOKEN_REFRESH_DEADLINE.toSeconds());
  }

  @Test
  void timeoutSettingsMustBePositive() {
    // a timer can't be set for 0, and a 0 would otherwise break every request
    assertThrows(
        IllegalStateException.class,
        () -> WebClientFactory.positiveSeconds("ide-sidecar.webclient.request-timeout-seconds", 0)
    );
    assertEquals(
        Duration.ofSeconds(1),
        WebClientFactory.positiveSeconds("ide-sidecar.webclient.request-timeout-seconds", 1)
    );
  }

  @Test
  void getDefaultWebClientOptionsIncludesUserAgent() {
    var userAgent = webClientFactory.getDefaultWebClientOptions().getUserAgent();
    assertTrue(userAgent.contains("Confluent-for-VSCode/"));
  }


  @Test
  public void webClientOptionsShouldContainUserAgentOnCreation() {
    UrlPattern urlPattern = urlEqualTo("/some-endpoint");
    // Register the WireMock stub
    wireMockServer.stubFor(
        WireMock.get(urlPattern)
            .willReturn(
                aResponse()
                    .withStatus(200)
                    .withBody("{\"message\":\"success\"}")
            )
    );

    String userAgent = webClientFactory.getDefaultWebClientOptions().getUserAgent();

    // Assert that this matches what SidecarInfo tells us the user agent is
    assertEquals(userAgent, sidecarInfo.getUserAgent());

    WebClient webClient = webClientFactory.getWebClient();
    webClient
        .getAbs(wireMockServer.baseUrl() + "/some-endpoint")
        .send();

    webClient.get("/some-endpoint").send(ar -> {
      if (ar.succeeded()) {
        wireMockServer.verify(
            WireMock.getRequestedFor(urlPattern)
                .withHeader("User-Agent",
                    WireMock
                        .equalTo(userAgent)
                )
        );
      } else {
        Assertions.fail("Request failed");
      }
    });
  }

  @Test
  void getWebClientShouldReturnTheSameInstanceWhenCalledMultipleTimes() {
    var firstInstance = webClientFactory.getWebClient();
    var secondInstance = webClientFactory.getWebClient();

    assertSame(firstInstance, secondInstance);
  }
}
