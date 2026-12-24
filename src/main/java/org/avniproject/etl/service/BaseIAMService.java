package org.avniproject.etl.service;

import com.auth0.jwk.*;
import com.auth0.jwt.JWT;
import com.auth0.jwt.JWTVerifier;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.exceptions.JWTDecodeException;
import com.auth0.jwt.exceptions.JWTVerificationException;
import com.auth0.jwt.interfaces.Claim;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.auth0.jwt.interfaces.Verification;
import com.google.common.base.Strings;
import org.avniproject.etl.domain.User;
import org.avniproject.etl.repository.UserRepository;
import org.avniproject.etl.security.IAMAuthService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

import java.net.MalformedURLException;
import java.net.URL;
import java.security.interfaces.RSAPublicKey;


public abstract class BaseIAMService implements IAMAuthService {
    private final Logger logger = LoggerFactory.getLogger(BaseIAMService.class);
    private final UserRepository userRepository;

    protected BaseIAMService(UserRepository userRepository) {
        this.userRepository = userRepository;
    }

    private String getValueInToken(DecodedJWT jwt, String name) {
        Claim claim = jwt.getClaim(name);
        if (claim.isNull())
            return null;
        return claim.asString();
    }

    @Override
    public User getUserFromToken(String token) throws SigningKeyNotFoundException {
        logConfiguration();
        if (StringUtils.isEmpty(token))
            return null;

        DecodedJWT jwt = verifyAndDecodeToken(token);
        if (jwt == null)
            return null;

        String username = getValueInToken(jwt, getUsernameField());
        String userUUID = getValueInToken(jwt, getUserUuidField());

        return Strings.isNullOrEmpty(userUUID)
                ? userRepository.findByUsername(username)
                : userRepository.findByUuid(userUUID);
    }

    protected DecodedJWT verifyAndDecodeToken(String token) throws SigningKeyNotFoundException {
        Jwk jwk;
        DecodedJWT unverifiedJwt = null;
        try {
            unverifiedJwt = JWT.decode(token);
            JwkProvider provider = new GuavaCachedJwkProvider(new UrlJwkProvider(new URL(getJwkProviderUrl())));
            jwk = provider.get(unverifiedJwt.getKeyId());
        } catch (MalformedURLException e) {
            logger.error("Check the settings for public key " + getIssuer(), e);
            throw new RuntimeException(e);
        } catch (SigningKeyNotFoundException signingKeyNotFoundException) {
            throw signingKeyNotFoundException;
        } catch (JwkException e) {
            logger.error(String.format("Could not get public key for key id %s in the token claiming user %s", forLog(unverifiedJwt.getKeyId()), claimedUsername(unverifiedJwt)), e);
            throw new RuntimeException(e);
        } catch (JWTDecodeException e) {
            logger.error("Could not decode token: it is not a valid JWT", e);
            throw e;
        }

        try {
            RSAPublicKey publicKey = (RSAPublicKey) jwk.getPublicKey();
            Algorithm algorithm = Algorithm.RSA256(publicKey, null);
            Verification verification = JWT.require(algorithm)
                    .withIssuer(getIssuer())
                    .withAudience(getAudience())
                    .acceptLeeway(240);
            addClaim(verification);
            JWTVerifier verifier = verification.build();
            logger.debug(String.format("Verifying token for issuer: %s, token_use: id and audience: %s",
                    this.getIssuer(), getAudience()));
            return verifier.verify(token);

        } catch (InvalidPublicKeyException e) {
            logger.error("Check the settings for public key " + getIssuer(), e);
            throw new RuntimeException(e);
        } catch (JWTDecodeException e) {
            logger.error("Could not decode token claiming user " + claimedUsername(unverifiedJwt), e);
            throw new RuntimeException(e);
        } catch (JWTVerificationException e) {
            logger.error("Could not verify token claiming user " + claimedUsername(unverifiedJwt), e);
            throw new RuntimeException(e);
        }
    }

    protected abstract String getUserUuidField();

    protected abstract String getUsernameField();

    protected abstract void addClaim(Verification verification);

    protected abstract String getAudience();

    protected abstract String getJwkProviderUrl();

    protected abstract String getIssuer();

    public abstract void logConfiguration();

    private String claimedUsername(DecodedJWT unverifiedJwt) {
        String username = getValueInToken(unverifiedJwt, getUsernameField());
        return username == null ? "<no username claim>" : forLog(username);
    }

    private static String forLog(String unverifiedValue) {
        if (unverifiedValue == null) return "<none>";
        String printable = unverifiedValue.replaceAll("[\\p{Cntrl}\\u0085\\u2028\\u2029]", "?");
        return printable.length() > 100 ? printable.substring(0, 100) + "..." : printable;
    }
}
