/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.auth;

import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.Map;
import java.util.UUID;

import javax.crypto.SecretKey;

import org.apache.commons.codec.digest.DigestUtils;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwsHeader;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;

public class TokenGenerator {

    private final SecretKey key;
    // Thread-safe, and much slower to build than to use
    private final JwtParser parser;

    public TokenGenerator(String secretKey) {
        this.key = Keys.hmacShaKeyFor(secretKey.getBytes(StandardCharsets.UTF_8));
        this.parser = Jwts.parserBuilder().setSigningKey(this.key).build();
    }

    public String create(Map<String, ?> payload, long expire) {
        return Jwts.builder()
                   .setClaims(payload)
                   // Expiration has second precision, so only the id tells two logins apart
                   .setId(UUID.randomUUID().toString())
                   .setExpiration(new Date(System.currentTimeMillis() + expire))
                   .signWith(this.key, SignatureAlgorithm.HS256)
                   .compact();
    }

    /**
     * Verify a signed token. Callers translate JJWT failures into their own
     * authentication or transport errors.
     */
    public Claims verify(String token) {
        Jws<Claims> claimsJws = this.parser.parseClaimsJws(token);
        return claimsJws.getBody();
    }

    /**
     * Verify the signature of a token and return its claims, even if the token
     * has expired. An unsigned token is rejected, expired or not.
     */
    public Claims verifySignature(String token) {
        try {
            return this.verify(token);
        } catch (ExpiredJwtException e) {
            // Only a signed token has its signature checked before the expiration
            if (e.getHeader() instanceof JwsHeader) {
                return e.getClaims();
            }
            throw e;
        }
    }

    /**
     * Identify a verified token without keeping the token itself. The digest
     * covers the claims rather than the token text, because one signed token
     * can be written in several ways that all pass {@link #verify(String)}.
     */
    public static String fingerprint(Claims claims) {
        // Tokens issued by earlier versions have no id
        String id = claims.getId() == null ? "" : claims.getId();
        return DigestUtils.sha256Hex(claims.getExpiration().getTime() + "\n" + id + "\n" +
                                     claims.get(AuthConstant.TOKEN_USER_NAME));
    }
}
