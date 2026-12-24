package org.avniproject.etl.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.exceptions.JWTDecodeException;
import com.auth0.jwt.interfaces.Verification;
import org.avniproject.etl.domain.User;
import org.avniproject.etl.repository.UserRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.util.Base64;
import java.util.Date;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class BaseIAMServiceTest {
    private static final String ISSUER = "https://sign-in.example.org/pool";
    private static final String AUDIENCE = "avni-app";
    private static final long ONE_HOUR = 60 * 60 * 1000;

    @TempDir
    Path directory;

    private final Logger rootLogger = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
    private final ListAppender<ILoggingEvent> log = new ListAppender<>();
    private final UserRepository userRepository = mock(UserRepository.class);
    private KeyPair publishedKeys;
    private BaseIAMService service;

    @BeforeEach
    public void publishKeyAndCaptureLog() throws Exception {
        publishedKeys = newKeys();
        Path jwks = directory.resolve("jwks.json");
        Files.writeString(jwks, jwksWith((RSAPublicKey) publishedKeys.getPublic()));
        service = new TestIAMService(userRepository, jwks.toUri().toString());
        log.start();
        rootLogger.addAppender(log);
    }

    @AfterEach
    public void stopCapturingLog() {
        rootLogger.detachAppender(log);
    }

    @Test
    public void validTokenGivesTheUser() throws Exception {
        User user = new User("asha@example", "uuid-asha", 1L);
        when(userRepository.findByUuid("uuid-asha")).thenReturn(user);

        assertSame(user, service.getUserFromToken(token("asha@example", AUDIENCE, ONE_HOUR, publishedKeys)));
    }

    @Test
    public void expiredTokenIsRefusedAndNotLogged() {
        assertRefusedAndLoggedByUsername(token("asha@example", AUDIENCE, -ONE_HOUR, publishedKeys));
    }

    @Test
    public void tokenSignedWithAnotherKeyIsRefusedAndNotLogged() throws Exception {
        assertRefusedAndLoggedByUsername(token("asha@example", AUDIENCE, ONE_HOUR, newKeys()));
    }

    @Test
    public void tokenForAnotherAppIsRefusedAndNotLogged() {
        assertRefusedAndLoggedByUsername(token("asha@example", "another-app", ONE_HOUR, publishedKeys));
    }

    @Test
    public void textThatIsNotATokenIsRefusedAndNotLogged() {
        String text = "not-a-token-at-all";

        assertThrows(JWTDecodeException.class, () -> service.getUserFromToken(text));

        assertTrue(logged().contains("Could not decode token: it is not a valid JWT"), logged());
        assertFalse(logged().contains(text), logged());
    }

    @Test
    public void claimedUsernameIsLoggedOnOneLineAndCutShort() {
        String username = "asha\nINFO made-up line " + "x".repeat(200);

        assertThrows(RuntimeException.class, () -> service.getUserFromToken(token(username, AUDIENCE, -ONE_HOUR, publishedKeys)));

        assertTrue(logged().contains("claiming user asha?INFO made-up line xxx"), logged());
        assertFalse(logged().contains("x".repeat(100)), logged());
    }

    private void assertRefusedAndLoggedByUsername(String token) {
        assertThrows(RuntimeException.class, () -> service.getUserFromToken(token));

        assertTrue(logged().contains("Could not verify token claiming user asha@example"), logged());
        for (String part : token.split("\\.")) {
            assertFalse(logged().contains(part), logged());
        }
    }

    private String logged() {
        return log.list.stream()
                .map(event -> event.getFormattedMessage() + messagesOf(event.getThrowableProxy()))
                .collect(Collectors.joining("\n"));
    }

    private String messagesOf(IThrowableProxy throwable) {
        return throwable == null ? "" : " | " + throwable.getMessage() + messagesOf(throwable.getCause());
    }

    private static String token(String username, String audience, long expiresIn, KeyPair keys) {
        return JWT.create()
                .withKeyId("key-1")
                .withIssuer(ISSUER)
                .withAudience(audience)
                .withExpiresAt(new Date(System.currentTimeMillis() + expiresIn))
                .withClaim("username", username)
                .withClaim("userUUID", "uuid-asha")
                .sign(Algorithm.RSA256((RSAPublicKey) keys.getPublic(), (RSAPrivateKey) keys.getPrivate()));
    }

    private static KeyPair newKeys() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        return generator.generateKeyPair();
    }

    private static String jwksWith(RSAPublicKey key) {
        return String.format("{\"keys\":[{\"kid\":\"key-1\",\"kty\":\"RSA\",\"alg\":\"RS256\",\"use\":\"sig\",\"n\":\"%s\",\"e\":\"%s\"}]}",
                base64(key.getModulus()), base64(key.getPublicExponent()));
    }

    private static String base64(BigInteger number) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(number.toByteArray());
    }

    private static class TestIAMService extends BaseIAMService {
        private final String jwksUrl;

        private TestIAMService(UserRepository userRepository, String jwksUrl) {
            super(userRepository);
            this.jwksUrl = jwksUrl;
        }

        @Override
        protected String getUserUuidField() {
            return "userUUID";
        }

        @Override
        protected String getUsernameField() {
            return "username";
        }

        @Override
        protected void addClaim(Verification verification) {
        }

        @Override
        protected String getAudience() {
            return AUDIENCE;
        }

        @Override
        protected String getJwkProviderUrl() {
            return jwksUrl;
        }

        @Override
        protected String getIssuer() {
            return ISSUER;
        }

        @Override
        public void logConfiguration() {
        }
    }
}
