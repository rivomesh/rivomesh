package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import io.github.rivomesh.Model;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;

/** Authorization code login with one configured issuer and one pinned signing key. */
final class OidcBrowserLogin {
    static final String ROOT="/auth/oidc/", START=ROOT+"start", CALLBACK=ROOT+"callback";
    static final String BACK_CHANNEL_LOGOUT=ROOT+"backchannel-logout";
    private static final String LOGOUT_EVENT="http://schemas.openid.net/event/backchannel-logout";
    static final String COOKIE="__Host-rivomesh-oidc";
    private static final int ATTEMPT_SECONDS=300, MAX_DOCUMENT=48*1024, MAX_ID_TOKEN=24*1024;
    private static final Duration REQUEST_LIMIT=Duration.ofSeconds(8);
    private static final int CALLBACK_QUERY_LIMIT=8192, BINDING_LIMIT=1024;
    private static final ObjectMapper STRICT=new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Base64.Encoder URL64=Base64.getUrlEncoder().withoutPadding();

    enum Rejection {
        CREDENTIAL_REJECTED, CALLBACK_INVALID, BINDING_MISSING, BINDING_INVALID, STATE_MISMATCH,
        ATTEMPT_UNAVAILABLE, PROVIDER_AUTHORIZATION_DENIED, TOKEN_EXCHANGE_REJECTED,
        TOKEN_RESPONSE_INVALID, USER_INFO_REJECTED, USER_INFO_SUBJECT_INVALID,
        LOCAL_ACCOUNT_UNAVAILABLE
    }
    static final class Denied extends RuntimeException {
        final Rejection reason;
        Denied() { this(Rejection.CREDENTIAL_REJECTED); }
        Denied(Rejection reason) { this.reason = reason; }
    }
    static final class Unavailable extends RuntimeException {}
    private record Attempt(String state, String nonce, String verifier, String previousSession, long issuedAt,
                           MaxKeyTokenBased.Token maxKeyToken) {}
    record Start(String location,String binding) {}
    record Login(AccountDirectory.ExternalIdentity identity,long expiresAt,String previousSession,
                 BrowserSessions.OidcSession oidcSession, String displayName) {}
    record Logout(String providerSessionHash,long expiresAt) {}
    private record MaxKeyEndpoints(String userInfo, String ticket, boolean required) {}

    private final PlatformConfig.Oidc settings;
    interface AttemptStore {
        void beginOidc(String stateHash, long lifetimeMillis);
        boolean consumeOidc(String stateHash);
    }

    private final AttemptStore store;
    private final ControlCipher cipher;
    private final String redirect,scope,publicPath;
    private final boolean secureCookie;
    private final RSAPublicKey signingKey;
    private final HttpClient http;
    private final Clock clock;
    private final MaxKeyEndpoints maxKeyEndpoints;
    private final SecureRandom random=new SecureRandom();

    OidcBrowserLogin(PlatformConfig config, SharedAccessStore store, HttpClient transport, Clock clock) {
        this(config.oidc, config.sessions, store,
                new ControlCipher(config.cluster.taskKey, config.cluster.id, store.identity), "", transport, clock, false, false);
        validate(config);
    }

    OidcBrowserLogin(PlatformConfig.Oidc settings, PlatformConfig.Sessions sessions, AttemptStore store,
                     ControlCipher cipher, String revision, HttpClient transport, Clock clock, boolean standalone) {
        this(settings, sessions, store, cipher, revision, transport, clock, standalone, true);
    }

    private OidcBrowserLogin(PlatformConfig.Oidc settings, PlatformConfig.Sessions sessions, AttemptStore store,
                             ControlCipher cipher, String revision, HttpClient transport, Clock clock,
                             boolean standalone, boolean inferMaxKeyEndpoints) {
        validateSettings(sessions, settings, standalone);
        this.settings=settings;
        this.maxKeyEndpoints = maxKeyEndpoints(settings, inferMaxKeyEndpoints);
        this.store=store;
        this.clock=clock;
        this.cipher=cipher;
        var address = sessions.publicAddress();
        this.redirect = address.publicUrl(CALLBACK);
        this.publicPath = address.path();
        this.secureCookie=sessions.secureCookie;
        this.signingKey=switch(settings.method()){
            case OIDC, JWT, TOKEN_BASED, SAML -> key(settings.rsaPublicKey);
            default -> null;
        };
        this.http=transport==null?HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4))
                .followRedirects(HttpClient.Redirect.NEVER).build():transport;
        String profile = String.join("\n", settings.issuer,settings.authorizationEndpoint,
                Objects.toString(settings.tokenEndpoint,""),Objects.toString(settings.clientId,""),Objects.toString(settings.keyId,""),
                Objects.toString(settings.rsaPublicKey,""),redirect,settings.method().name(),
                Objects.toString(maxKeyEndpoints == null ? settings.userInfoEndpoint : maxKeyEndpoints.userInfo(),""));
        if (maxKeyEndpoints != null)
            profile += "\n" + maxKeyEndpoints.ticket() + "\n" + Objects.toString(settings.maxKeyAuthorizationEndpoint,"");
        this.scope="oidc-browser/"+AccountDirectory.hash(profile) + (revision.isEmpty() ? "" : "/" + revision);
    }

    static void validate(PlatformConfig config){
        if(config.cluster==null||!config.cluster.sharedAccess||!config.cluster.sharedTasks
                ||config.cluster.role==ClusterConfig.Role.AGENT
                ||maxKeyEndpoints(config.oidc, false)!=null) throw configuration();
        validateSharedSettings(config.sessions, config.oidc);
    }

    static void validateSharedSettings(PlatformConfig.Sessions sessions, PlatformConfig.Oidc settings) {
        validateSettings(sessions, settings, false);
        if ((!sessions.secureCookie && !sessions.explicitHttp()) || !"https".equals(URI.create(settings.issuer).getScheme())) throw configuration();
    }

    static void validateSettings(PlatformConfig.Sessions sessions, PlatformConfig.Oidc p, boolean standalone) {
        if(!validBrowserOrigin(sessions, standalone)||p==null||!validIssuer(p.issuer)||!sameOrigin(p.issuer,p.authorizationEndpoint))
            throw configuration();
        boolean nativeToken = p.nativeMaxKeyToken();
        var maxKey = maxKeyEndpoints(p, true);
        if ((p.maxKeyAuthorizationEndpoint != null || p.maxKeyTokenKey != null) && !nativeToken
                || p.maxKeyTicketEndpoint != null && maxKey == null
                || p.userInfoEndpoint != null && !sameOrigin(p.issuer, p.userInfoEndpoint)
                || maxKey != null && (!sameOrigin(p.issuer, maxKey.ticket()) || !sameOrigin(p.issuer, maxKey.userInfo())))
            throw configuration();
        if (nativeToken) {
            if (!sameOrigin(p.issuer, p.maxKeyAuthorizationEndpoint) || !sameOrigin(p.issuer, p.tokenEndpoint)
                    || maxKey == null || p.backChannelLogout || !identifier(p.clientId,128)
                    || !identifier(p.keyId,128) || !visible(p.clientSecret,2048) || p.clientSecret.contains("${")
                    || p.maxKeyTokenKey == null || !p.maxKeyTokenKey.matches("[A-Za-z0-9_-]{16}"))
                throw configuration();
            key(p.rsaPublicKey);
            return;
        }
        switch(p.method()){
            case CAS -> {
                if(!sameOrigin(p.issuer,p.tokenEndpoint)||p.clientId!=null||p.clientSecret!=null||p.userInfoEndpoint!=null
                        ||p.keyId!=null||p.rsaPublicKey!=null||p.backChannelLogout)throw configuration();
            }
            case OAUTH2, OIDC -> {
                if(!sameOrigin(p.issuer,p.tokenEndpoint)||!identifier(p.clientId,128)
                        ||!visible(p.clientSecret,2048)||p.clientSecret.contains("${"))throw configuration();
                if(p.method()==PlatformConfig.Oidc.Protocol.OAUTH2){
                    if(!sameOrigin(p.issuer,p.userInfoEndpoint)||p.keyId!=null||p.rsaPublicKey!=null||p.backChannelLogout)
                        throw configuration();
                }else{
                    if(!identifier(p.keyId,128))throw configuration();
                    key(p.rsaPublicKey);
                }
            }
            case JWT, TOKEN_BASED, SAML -> {
                if(p.tokenEndpoint!=null||p.userInfoEndpoint!=null||p.clientSecret!=null||p.backChannelLogout)
                    throw configuration();
                if(p.method()!=PlatformConfig.Oidc.Protocol.SAML){
                    if(!identifier(p.clientId,128)||!identifier(p.keyId,128))throw configuration();
                }else if(!validIssuer(p.clientId)||p.keyId!=null)throw configuration();
                key(p.rsaPublicKey);
            }
            case FORM_BASED -> {
                if(p.tokenEndpoint!=null||p.userInfoEndpoint!=null||p.clientId!=null||p.clientSecret!=null
                        ||p.keyId!=null||p.rsaPublicKey!=null||p.backChannelLogout)throw configuration();
            }
        }
    }

    private static MaxKeyEndpoints maxKeyEndpoints(PlatformConfig.Oidc settings, boolean infer) {
        boolean nativeToken = settings.nativeMaxKeyToken();
        if (!nativeToken && settings.method() != PlatformConfig.Oidc.Protocol.OIDC) return null;
        boolean explicit = nativeToken || settings.maxKeyTicketEndpoint != null;
        String authorization = nativeToken ? settings.maxKeyAuthorizationEndpoint : settings.authorizationEndpoint;
        String suffix = "/authz/oauth/v20/authorize";
        String base = authorization != null && authorization.endsWith(suffix)
                ? authorization.substring(0, authorization.length() - suffix.length()) : null;
        // Resolve only the published sibling routes of the configured MaxKey authorization/token pair.
        // Never take a destination URL from token claims or a provider response.
        if (base != null && !(base + "/authz/oauth/v20/token").equals(settings.tokenEndpoint)) base = null;
        if (!explicit && (!infer || base == null)) return null;
        String userInfo = settings.userInfoEndpoint != null || base == null ? settings.userInfoEndpoint
                : base + "/api/connect/v10/userinfo";
        String ticket = settings.maxKeyTicketEndpoint != null || base == null ? settings.maxKeyTicketEndpoint
                : base + "/onlineticket/validate";
        return new MaxKeyEndpoints(userInfo, ticket, explicit);
    }

    private static boolean sameOrigin(String issuer,String endpoint){
        if(!validIssuer(endpoint))return false;
        var source=URI.create(issuer);
        var uri=URI.create(endpoint);
        return source.getScheme().equals(uri.getScheme())&&source.getRawAuthority().equals(uri.getRawAuthority());
    }

    private static RSAPublicKey key(String encoded){
        try{
            if(encoded==null||encoded.length()>1024)throw configuration();
            byte[] der=Base64.getDecoder().decode(encoded);
            if(!Base64.getEncoder().encodeToString(der).equals(encoded))throw configuration();
            RSAPublicKey key=(RSAPublicKey)KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
            int bits=key.getModulus().bitLength();
            if(bits<2048||bits>4096)throw configuration();
            return key;
        }catch(Exception invalid){throw configuration();}
    }

    static boolean validBrowserOrigin(PlatformConfig.Sessions sessions, boolean standalone) {
        if (!sessions.enabled || sessions.publicOrigin == null) return false;
        try {
            var address = sessions.publicAddress();
            return sessions.secureCookie || standalone || sessions.explicitHttp() || localHttp(URI.create(address.origin()));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static boolean localHttp(URI uri) {
        return "http".equals(uri.getScheme())
                && List.of("localhost", "127.0.0.1", "[::1]").contains(uri.getHost());
    }

    static boolean validIssuer(String value) {
        var uri = ConsoleAddress.webUri(value);
        return uri != null && ("https".equals(uri.getScheme()) || localHttp(uri));
    }

    static boolean validSubject(String value){return visible(value,255);}
    private static boolean visible(String value,int maximum){
        return value!=null&&!value.isEmpty()&&value.length()<=maximum&&value.chars().allMatch(c->c>=33&&c<=126);
    }
    private static boolean identifier(String value,int maximum){
        return visible(value,maximum)&&value.matches("[A-Za-z0-9._~-]+");
    }
    private static IllegalArgumentException configuration(){return new IllegalArgumentException("OIDC_CONFIG_INVALID");}

    Start begin(String previousSession)throws Exception{
        Attempt attempt = newAttempt(previousSession, null);
        String query=switch(settings.method()){
            case CAS -> form("service",redirect,"state",attempt.state());
            case JWT, TOKEN_BASED, FORM_BASED -> "";
            case SAML -> form("SAMLRequest",SamlBrowserAssertion.request(attempt.state(),settings.clientId,
                    redirect,settings.authorizationEndpoint,clock.instant()),"RelayState",attempt.state());
            case OIDC, OAUTH2 -> codeQuery(attempt, settings.method()==PlatformConfig.Oidc.Protocol.OAUTH2?"read":"openid profile");
        };
        return start(attempt, settings.authorizationEndpoint, query);
    }

    private Attempt newAttempt(String previous, MaxKeyTokenBased.Token token) {
        return new Attempt(secret(), secret(), secret(), opaque(previous) ? previous : null,
                clock.instant().getEpochSecond(), token);
    }

    private String codeQuery(Attempt attempt, String requestedScope) throws Exception {
        String challenge = URL64.encodeToString(MessageDigest.getInstance("SHA-256")
                .digest(attempt.verifier().getBytes(StandardCharsets.US_ASCII)));
        return form("response_type", "code", "scope", requestedScope, "client_id", settings.clientId,
                "redirect_uri", redirect, "state", attempt.state(), "nonce", attempt.nonce(),
                "code_challenge", challenge, "code_challenge_method", "S256");
    }

    private Start start(Attempt attempt, String endpoint, String query) throws IOException {
        String binding = cipher.seal(scope, Model.JSON.writeValueAsString(attempt));
        store.beginOidc(AccountDirectory.hash(attempt.state()), ATTEMPT_SECONDS*1000L);
        return new Start(endpoint + (query.isEmpty() ? "" : "?" + query), binding);
    }

    boolean nativeMaxKeyToken() { return settings.nativeMaxKeyToken(); }

    boolean usesCodeCallback() {
        return settings.method() == PlatformConfig.Oidc.Protocol.OIDC
                || settings.method() == PlatformConfig.Oidc.Protocol.OAUTH2 || nativeMaxKeyToken();
    }

    String codeAttemptKey(String rawQuery, String binding) {
        var values = query(rawQuery);
        var attempt = validateCallbackBinding(values, binding);
        if (values.containsKey("error") || !visible(values.get("code"), 2048))
            throw new Denied(Rejection.CALLBACK_INVALID);
        return AccountDirectory.hash(attempt.state());
    }

    Start continueMaxKeyToken(String form, String binding, String origin) throws Exception {
        if (!nativeMaxKeyToken()) throw new Denied();
        var values = formValues(form, MAX_DOCUMENT);
        var attempt = postAttempt(values, binding, origin);
        if (attempt.maxKeyToken() != null || values.size() != 1) throw new Denied();
        var token = MaxKeyTokenBased.read(values.get("token"), settings.maxKeyTokenKey, attempt.issuedAt(), clock.instant());
        var next = newAttempt(attempt.previousSession(), token);
        // MaxKey's native token is not signed. Bind its claims to an independent browser authorization code.
        return start(next, settings.maxKeyAuthorizationEndpoint, codeQuery(next, "openid profile") + "&prompt=none");
    }

    boolean usesPostCallback(){
        return switch(settings.method()){case JWT, TOKEN_BASED, SAML, FORM_BASED -> true; default -> false;};
    }

    Login finish(String rawQuery,String binding){
        if(usesPostCallback()&&!nativeMaxKeyToken())throw new Denied();
        Map<String,String> values=query(rawQuery);
        Attempt attempt=validateCallbackBinding(values,binding);
        if(!store.consumeOidc(AccountDirectory.hash(attempt.state())))throw new Denied(Rejection.ATTEMPT_UNAVAILABLE);
        if(values.containsKey("error"))throw new Denied(Rejection.PROVIDER_AUTHORIZATION_DENIED);
        if(settings.method()==PlatformConfig.Oidc.Protocol.CAS)
            return validatedCas(values.get("ticket"),attempt);
        String code=values.get("code");
        if(!visible(code,2048))throw new Denied();
        var response=exchange(code,attempt.verifier());
        if(settings.method()==PlatformConfig.Oidc.Protocol.OAUTH2)return oauthIdentity(response,attempt);
        return identity(response,attempt);
    }
    private Attempt validateCallbackBinding(Map<String,String> values, String binding) {
        String state=values.get("state"),issuer=values.get("iss");
        Attempt attempt=attempt(binding);
        if(nativeMaxKeyToken() && attempt.maxKeyToken() == null
                || !opaque(state)||!equal(attempt.state(),state)||(issuer!=null&&!settings.issuer.equals(issuer)))
            throw new Denied(Rejection.STATE_MISMATCH);
        return attempt;
    }
    private Attempt postAttempt(Map<String,String> values,String binding,String origin){
        var issuer=URI.create(settings.issuer);
        String provider=issuer.getScheme()+"://"+issuer.getRawAuthority();
        if(!usesPostCallback()||!provider.equals(origin))throw new Denied();
        var attempt=attempt(binding);
        if(settings.method()==PlatformConfig.Oidc.Protocol.SAML&&!equal(attempt.state(),values.get("RelayState")))
            throw new Denied();
        if(!store.consumeOidc(AccountDirectory.hash(attempt.state())))throw new Denied();
        return attempt;
    }

    Login finishPost(String form,String binding,String origin){
        if (nativeMaxKeyToken()) throw new Denied();
        var values=formValues(form,MAX_DOCUMENT*3);
        var attempt=postAttempt(values,binding,origin);
        if(settings.method()==PlatformConfig.Oidc.Protocol.SAML){
            if(values.size()!=2)throw new Denied();
            var assertion=SamlBrowserAssertion.verify(values.get("SAMLResponse"),signingKey,settings.issuer,
                    settings.clientId,redirect,attempt.state(),clock.instant());
            return new Login(AccountDirectory.ExternalIdentity.of(settings.issuer,assertion.subject()),
                    assertion.sessionExpiresAt(),attempt.previousSession(),null,assertion.subject());
        }
        String field=switch(settings.method()){
            case JWT -> "jwt";
            case TOKEN_BASED -> "token";
            default -> throw new Denied();
        };
        if(values.size()!=1)throw new Denied();
        try{
            var claims=verifiedClaims(values.get(field),false);
            String jwtId=claims.path("jti").textValue(),subject=claims.path("sub").textValue();
            long now=clock.instant().getEpochSecond(),issued=seconds(claims.path("iat")),expires=seconds(claims.path("exp"));
            if(!validSubject(subject)||!validSubject(jwtId)||issued<attempt.issuedAt()||issued>now+60
                    ||expires<=now||expires<=issued||expires>issued+ATTEMPT_SECONDS
                    ||claims.has("nbf")&&seconds(claims.path("nbf"))>now)throw new Denied();
            store.beginOidc(AccountDirectory.hash("jwt\n"+settings.issuer+"\n"+settings.clientId+"\n"+jwtId),(expires-now)*1000L);
            return new Login(AccountDirectory.ExternalIdentity.of(settings.issuer,subject),
                    Long.MAX_VALUE,attempt.previousSession(),null,organizationDisplayName(claims, MissingNode.getInstance(), subject));
        }catch(Denied|Unavailable invalid){throw invalid;}
        catch(Exception invalid){throw new Denied();}
    }

    record FormCredentials(String username,String password,String previousSession){}
    boolean usesFormCredentials(){return settings.method()==PlatformConfig.Oidc.Protocol.FORM_BASED;}
    FormCredentials formCredentials(String form,String binding,String origin){
        var values=formValues(form,8192);
        var attempt=postAttempt(values,binding,origin);
        String username=values.get("username"),password=values.get("password");
        if(values.size()!=2||!identifier(username,64)||password==null||password.isEmpty()||password.length()>1024)
            throw new Denied();
        return new FormCredentials(username,password,attempt.previousSession());
    }

    private Attempt attempt(String binding){
        if(binding==null||binding.isEmpty())throw new Denied(Rejection.BINDING_MISSING);
        if(binding.length()>BINDING_LIMIT)throw new Denied(Rejection.BINDING_INVALID);
        try{
            Attempt attempt=STRICT.readValue(cipher.open(scope,binding),Attempt.class);
            if(attempt==null||!opaque(attempt.state())||!opaque(attempt.nonce())||!opaque(attempt.verifier()))
                throw new Denied(Rejection.BINDING_INVALID);
            return attempt;
        }catch(IOException|TaskService.Conflict malformed){throw new Denied(Rejection.BINDING_INVALID);}
    }

    private static Map<String,String> query(String raw){
        try { return formValues(raw,CALLBACK_QUERY_LIMIT); }
        catch (Denied invalid) { throw new Denied(Rejection.CALLBACK_INVALID); }
    }
    private static Map<String,String> formValues(String raw,int limit){
        if(raw==null||raw.isEmpty()||raw.length()>limit)throw new Denied();
        Map<String,String> values=new HashMap<>();
        try{
            for(String field:raw.split("&",-1)){
                String[] pair=field.split("=",2);
                if(pair.length!=2||!identifier(pair[0],64)
                        ||values.putIfAbsent(pair[0],URLDecoder.decode(pair[1],StandardCharsets.UTF_8))!=null||values.size()>12)
                    throw new Denied();
            }
        }catch(IllegalArgumentException malformed){throw new Denied();}
        return values;
    }

    private JsonNode exchange(String code,String verifier){
        String credentials=encoded(settings.clientId)+":"+encoded(settings.clientSecret);
        String body=form("grant_type","authorization_code","code",code,"redirect_uri",redirect,"code_verifier",verifier);
        HttpRequest request=HttpRequest.newBuilder(URI.create(settings.tokenEndpoint)).timeout(REQUEST_LIMIT)
                .header("Content-Type","application/x-www-form-urlencoded").header("Accept","application/json")
                .header("Authorization","Basic "+Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.US_ASCII)))
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        HttpResponse<byte[]> raw;
        try {
            raw = providerResponse(request);
        } catch (Denied rejected) {
            throw new Denied(Rejection.TOKEN_EXCHANGE_REJECTED);
        }
        try {
            return json(raw);
        } catch (Denied invalid) {
            throw new Denied(Rejection.TOKEN_RESPONSE_INVALID);
        }
    }

    private static String idToken(JsonNode json){
        JsonNode standard=json.get("id_token");
        // MaxKey 4.2.0 emits the signed ID token inside its token response object.
        JsonNode wrapped=json.path("additionalInformation").get("id_token");
        if(standard!=null&&wrapped!=null)throw new Denied();
        JsonNode supplied=standard==null?wrapped:standard;
        String token=supplied==null?null:supplied.textValue();
        if(token==null||token.length()>MAX_ID_TOKEN)throw new Denied();
        return token;
    }

    private Login oauthIdentity(JsonNode response,Attempt attempt){
        var expiry = response.path(response.has("expires_in") ? "expires_in" : "expiresIn");
        if (!expiry.isIntegralNumber() || !expiry.canConvertToLong() || expiry.longValue() < 1)
            throw new Denied(Rejection.TOKEN_RESPONSE_INVALID);
        JsonNode claims;
        try {
            claims = userInfo(response, settings.userInfoEndpoint);
        } catch (Denied rejected) {
            if (rejected.reason != Rejection.CREDENTIAL_REJECTED) throw rejected;
            throw new Denied(Rejection.USER_INFO_REJECTED);
        }
        String subject = claims.path(claims.has("userId") ? "userId" : "userid").textValue();
        if (!validSubject(subject)) throw new Denied(Rejection.USER_INFO_SUBJECT_INVALID);
        return new Login(AccountDirectory.ExternalIdentity.of(settings.issuer, subject),
                Long.MAX_VALUE, attempt.previousSession(), null, organizationDisplayName(claims, MissingNode.getInstance(), subject));
    }

    private static String providerDisplayName(JsonNode claims, String subject) {
        String fullName = displayNameClaim(claims, subject,
                "displayName", "display_name", "displayname", "realName", "realname", "name", "cn");
        if (fullName != null) return fullName;
        String given = displayNameClaim(claims, subject, "given_name", "givenName");
        String family = displayNameClaim(claims, subject, "family_name", "familyName", "surname");
        if (given != null && family != null) {
            String combined = given + " " + family;
            if (AccountGrants.validName(combined)) return combined;
        }
        return given != null ? given : family;
    }

    private static String displayNameClaim(JsonNode claims, String subject, String... fields) {
        for (String field : fields) {
            String name = claims.path(field).textValue();
            if (name != null && !subject.equals(name.strip()) && AccountGrants.validName(name.strip())) return name.strip();
        }
        return null;
    }

    private static String organizationDisplayName(JsonNode claims, JsonNode info, String subject) {
        String name = providerDisplayName(info, subject);
        if (name == null) name = providerDisplayName(claims, subject);
        if (name == null) name = displayNameClaim(info, subject, "preferred_username", "nickname");
        if (name == null) name = displayNameClaim(claims, subject, "preferred_username", "nickname");
        return name == null ? subject : name;
    }
    private JsonNode userInfo(JsonNode response, String endpoint) {
        if (response.has("access_token") && response.has("value")) throw new Denied(Rejection.TOKEN_RESPONSE_INVALID);
        String access = (response.has("access_token") ? response.path("access_token") : response.path("value")).textValue();
        if (!visible(access,4096) || !access.matches("[A-Za-z0-9._~+/=-]+")) throw new Denied(Rejection.TOKEN_RESPONSE_INVALID);
        var request = HttpRequest.newBuilder(URI.create(endpoint)).timeout(REQUEST_LIMIT)
                .header("Accept","application/json").header("Authorization","Bearer "+access).GET().build();
        return json(providerResponse(request));
    }

    private Login validatedCas(String ticket,Attempt attempt){
        if(!visible(ticket,512)||!ticket.matches("ST-[A-Za-z0-9._-]+"))throw new Denied();
        var validate=HttpRequest.newBuilder(URI.create(settings.tokenEndpoint)).timeout(REQUEST_LIMIT)
                .header("Accept","application/xml").header("Content-Type","application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form("service",redirect,"ticket",ticket,"format","XML"))).build();
        var result=providerResponse(validate);
        try{
            var factory=DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl",true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD,"");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA,"");
            var root=factory.newDocumentBuilder().parse(new ByteArrayInputStream(result.body())).getDocumentElement();
            if(!casElement(root,"serviceResponse"))throw new Denied();
            Element success=casChild(root,"authenticationSuccess");
            if(success==null||casChild(root,"authenticationFailure")!=null||casChild(success,"proxyGrantingTicket")!=null)
                throw new Denied();
            Element user=casChild(success,"user");
            if(user==null||user.getElementsByTagName("*").getLength()!=0)throw new Denied();
            return externalLogin(user.getTextContent(),attempt);
        }catch(Denied invalid){throw invalid;}
        catch(Exception invalid){throw new Denied();}
    }

    private static boolean casElement(Element element,String local){
        return "http://www.yale.edu/tp/cas".equals(element.getNamespaceURI())&&local.equals(element.getLocalName());
    }

    private static Element casChild(Element parent,String local){
        Element found=null;
        for(var child=parent.getFirstChild();child!=null;child=child.getNextSibling()){
            if(child instanceof Element element&&casElement(element,local)){
                if(found!=null)throw new Denied();
                found=element;
            }
        }
        return found;
    }

    private Login externalLogin(String subject,Attempt attempt){
        if(!validSubject(subject))throw new Denied();
        return new Login(AccountDirectory.ExternalIdentity.of(settings.issuer,subject),
                Long.MAX_VALUE,attempt.previousSession(),null,subject);
    }

    private static JsonNode json(HttpResponse<byte[]> result){
        var contentType=result.headers().firstValue("Content-Type").orElse("");
        if(!"application/json".equals(contentType.split(";",2)[0].trim().toLowerCase(Locale.ROOT)))throw new Denied();
        try{
            JsonNode json=STRICT.readTree(result.body());
            if(json==null||!json.isObject()||json.hasNonNull("error")||json.hasNonNull("OAuth2Exception"))throw new Denied();
            return json;
        }catch(IOException malformed){throw new Denied();}
    }

    private HttpResponse<byte[]> providerResponse(HttpRequest request) {
        return providerResponse(request, false);
    }

    private HttpResponse<byte[]> providerResponse(HttpRequest request, boolean allowNoContent){
        var response=http.sendAsync(request,ignored->new BoundedBody());
        try{
            HttpResponse<byte[]> result=response.get(REQUEST_LIMIT.toSeconds(),TimeUnit.SECONDS);
            if(result.statusCode()==400||result.statusCode()==401||result.statusCode()==403)throw new Denied();
            if(result.statusCode()!=200 && !(allowNoContent && result.statusCode()==204))throw new Unavailable();
            return result;
        }catch(InterruptedException interrupted){
            response.cancel(true);Thread.currentThread().interrupt();throw new Unavailable();
        }catch(TimeoutException timeout){
            response.cancel(true);throw new Unavailable();
        }catch(ExecutionException transport){throw new Unavailable();}
    }
    private static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final HttpResponse.BodySubscriber<byte[]> body=HttpResponse.BodySubscribers.ofByteArray();
        private Flow.Subscription subscription;
        private int remaining=MAX_DOCUMENT;
        public CompletionStage<byte[]> getBody(){return body.getBody();}
        public void onSubscribe(Flow.Subscription source){subscription=source;body.onSubscribe(source);}
        public void onNext(List<ByteBuffer> buffers){
            for(ByteBuffer buffer:buffers){
                if(buffer.remaining()>remaining){
                    subscription.cancel();
                    body.onError(new IOException("OIDC_BODY_LIMIT"));
                    return;
                }
                remaining-=buffer.remaining();
            }
            body.onNext(buffers);
        }
        public void onError(Throwable failure){body.onError(failure);}
        public void onComplete(){body.onComplete();}
    }

    private JsonNode verifiedClaims(String jwt, boolean logout)throws Exception {
        if(jwt==null||jwt.length()>MAX_ID_TOKEN)throw new Denied();
        String[] parts=jwt.split("\\.",-1);
        if(parts.length!=3)throw new Denied();
        JsonNode header=STRICT.readTree(segment(parts[0]));
        boolean jwtProfile=settings.method()==PlatformConfig.Oidc.Protocol.JWT;
        if(header==null||!header.isObject()||!"RS256".equals(header.path("alg").textValue())
                ||(!jwtProfile||header.has("kid"))&&!settings.keyId.equals(header.path("kid").textValue())
                ||header.has("crit")||header.has("b64")
                ||settings.method()==PlatformConfig.Oidc.Protocol.TOKEN_BASED&&!nativeMaxKeyToken()
                &&!"rivomesh-token+jwt".equals(header.path("typ").textValue()))
            throw new Denied();
        if(logout&&header.has("typ")&&!"JWT".equals(header.path("typ").textValue())
                &&!"logout+jwt".equals(header.path("typ").textValue()))throw new Denied();
        Signature signature=Signature.getInstance("SHA256withRSA");
        signature.initVerify(signingKey);
        signature.update((parts[0]+"."+parts[1]).getBytes(StandardCharsets.US_ASCII));
        if(!signature.verify(segment(parts[2])))throw new Denied();
        JsonNode claims=STRICT.readTree(segment(parts[1]));
        if(claims==null||!claims.isObject()||!settings.issuer.equals(claims.path("iss").textValue())
                ||!audience(claims.path("aud"))
                ||jwtProfile&&!header.has("kid")&&!settings.keyId.equals(claims.path("kid").textValue())
                ||claims.has("azp")&&!settings.clientId.equals(claims.path("azp").textValue()))
            throw new Denied();
        return claims;
    }

    private Login identity(JsonNode response,Attempt attempt){
        try{
            JsonNode claims=verifiedClaims(idToken(response),false);
            if(!equal(attempt.nonce(),claims.path("nonce").textValue()))throw new Denied();
            String subject=claims.path("sub").textValue();
            if(!validSubject(subject))throw new Denied();
            long now=clock.instant().getEpochSecond(),issued=seconds(claims.path("iat")),expires=seconds(claims.path("exp"));
            if(issued<0||issued>now+60||expires<=now||expires<=issued
                    ||claims.has("nbf")&&seconds(claims.path("nbf"))>now)
                throw new Denied();
            BrowserSessions.OidcSession provider = null;
            JsonNode info = MissingNode.getInstance();
            String sid = claims.path("sid").textValue();
            // Stock MaxKey wraps the signed ID token. Only use the inferred route after ID token verification.
            if (maxKeyEndpoints != null && (maxKeyEndpoints.required()
                    || !claims.has("sid") && response.path("additionalInformation").hasNonNull("id_token"))) {
                info = userInfo(response, maxKeyEndpoints.userInfo());
                String ticket = info.path("online_ticket").textValue();
                if (!subject.equals(info.path("sub").textValue()) || !audience(info.path("aud"))
                        || !MaxKeyTokenBased.validTicket(ticket) || !validOnlineTicket(ticket)) throw new Denied();
                var token = attempt.maxKeyToken();
                if (token != null) {
                    if (token.expires() <= now || !token.ticket().equals(ticket)
                            || !token.subject().equals(info.path("userId").textValue())) throw new Denied();
                    subject = token.subject();
                    store.beginOidc(AccountDirectory.hash("maxkey-token\n" + scope + "\n" + token.id()),
                            (token.expires()-now)*1000L);
                }
                String sealed = cipher.seal(scope + "/maxkey-ticket", ticket);
                provider = new BrowserSessions.OidcSession(sessionHash(validSubject(sid) ? sid : ticket),
                        Math.multiplyExact(Math.min(expires,now+ATTEMPT_SECONDS),1000),sealed);
            } else if(settings.backChannelLogout){
                if(!validSubject(sid)||issued<=now-ATTEMPT_SECONDS)throw new Denied();
                provider=new BrowserSessions.OidcSession(sessionHash(sid),
                        Math.multiplyExact(Math.min(expires,issued+ATTEMPT_SECONDS),1000));
            }
            if (info.isMissingNode() && settings.userInfoEndpoint != null) {
                try {
                    var profile = userInfo(response, settings.userInfoEndpoint);
                    if (subject.equals(profile.path("sub").textValue())) info = profile;
                } catch (Denied | Unavailable optionalProfile) {
                    // The signed identity is usable even when optional profile data is unavailable.
                }
            }
            return new Login(AccountDirectory.ExternalIdentity.of(settings.issuer,subject),
                    Math.multiplyExact(expires,1000),attempt.previousSession(),provider,
                    organizationDisplayName(claims, info, subject));
        }catch(Denied|Unavailable rejected){throw rejected;}
        catch(Exception malformed){throw new Denied();}
    }

    boolean recheckMaxKeySession(String sealedTicket) {
        if (maxKeyEndpoints == null) return false;
        String ticket;
        try {
            ticket = cipher.open(scope + "/maxkey-ticket", sealedTicket);
        } catch (TaskService.Conflict invalid) { return false; }
        return MaxKeyTokenBased.validTicket(ticket) && validOnlineTicket(ticket);
    }

    private boolean validOnlineTicket(String ticket) {
        var request = HttpRequest.newBuilder(URI.create(maxKeyEndpoints.ticket() + "?ticket=" + encoded(ticket)))
                .timeout(REQUEST_LIMIT).header("Accept","text/plain").GET().build();
        try {
            var result = providerResponse(request, true);
            String returned = new String(result.body(),StandardCharsets.UTF_8);
            if (returned.isEmpty()) return false;
            if (!equal(ticket,returned)) throw new Unavailable();
            return true;
        } catch (Denied rejected) { return false; }
    }

    boolean backChannelLogout(){return settings.backChannelLogout;}

    Logout logout(String form){
        try{
            JsonNode claims=verifiedClaims(formValues(form,MAX_DOCUMENT).get("logout_token"),true);
            String sid=claims.path("sid").textValue();
            if(!validSubject(sid)||!validSubject(claims.path("jti").textValue())
                    ||claims.has("nonce")||!claims.path("events").path(LOGOUT_EVENT).isObject())throw new Denied();
            long now=clock.instant().getEpochSecond(),issued=seconds(claims.path("iat")),expires=seconds(claims.path("exp"));
            if(issued<=now-ATTEMPT_SECONDS||issued>now+60||expires<=now||expires<=issued
                    ||claims.has("nbf")&&seconds(claims.path("nbf"))>now)throw new Denied();
            return new Logout(sessionHash(sid),Math.multiplyExact(Math.min(expires,issued+ATTEMPT_SECONDS),1000));
        }catch(Denied rejected){throw rejected;}
        catch(Exception malformed){throw new Denied();}
    }
    private String sessionHash(String sid){
        return AccountDirectory.hash(String.join("\n",settings.issuer,settings.clientId,sid));
    }
    private boolean audience(JsonNode value){
        return settings.clientId.equals(value.textValue())
                ||value.isArray()&&value.size()==1&&settings.clientId.equals(value.get(0).textValue());
    }
    private static long seconds(JsonNode number){
        if(!number.isIntegralNumber()||!number.canConvertToLong())throw new Denied();
        return number.longValue();
    }
    private static byte[] segment(String value){
        if(value.isEmpty()||!value.matches("[A-Za-z0-9_-]+"))throw new Denied();
        byte[] decoded=Base64.getUrlDecoder().decode(value);
        if(!URL64.encodeToString(decoded).equals(value))throw new Denied();
        return decoded;
    }
    private static String form(String... entries){
        StringBuilder result=new StringBuilder();
        for(int i=0;i<entries.length;i+=2){
            if(i>0)result.append('&');
            result.append(entries[i]).append('=').append(encoded(entries[i+1]));
        }
        return result.toString();
    }
    private static String encoded(String value){return URLEncoder.encode(value,StandardCharsets.UTF_8);}
    private String secret(){byte[] bytes=new byte[32];random.nextBytes(bytes);return URL64.encodeToString(bytes);}
    private static boolean opaque(String value){return value!=null&&value.matches("[A-Za-z0-9_-]{43}");}
    private static boolean equal(String expected,String supplied){
        return supplied!=null&&MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII),supplied.getBytes(StandardCharsets.UTF_8));
    }
    String cookieName(){return ConsoleAddress.cookieName("oidc", secureCookie, publicPath);}

    String setBinding(String binding){
        return cookieName()+"="+(binding==null?"":binding)+"; Path="+publicPath+"/; HttpOnly"
                +(secureCookie?"; Secure":"")+"; SameSite="+(secureCookie&&usesPostCallback()?"None":"Lax")
                +"; Max-Age="+(binding==null?0:ATTEMPT_SECONDS);
    }
}
