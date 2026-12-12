package io.github.rivomesh.platform;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.PublicKey;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.Set;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;
import javax.xml.XMLConstants;
import javax.xml.crypto.dsig.CanonicalizationMethod;
import javax.xml.crypto.dsig.DigestMethod;
import javax.xml.crypto.dsig.SignatureMethod;
import javax.xml.crypto.dsig.Transform;
import javax.xml.crypto.dsig.XMLSignature;
import javax.xml.crypto.dsig.XMLSignatureFactory;
import javax.xml.crypto.dsig.dom.DOMValidateContext;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;

/** SP-initiated SAML HTTP-Redirect and signed bearer assertions delivered by HTTP-POST. */
final class SamlBrowserAssertion {
    private static final String PROTOCOL = "urn:oasis:names:tc:SAML:2.0:protocol";
    private static final String ASSERTION = "urn:oasis:names:tc:SAML:2.0:assertion";
    private static final String BEARER = "urn:oasis:names:tc:SAML:2.0:cm:bearer";
    private static final String SUCCESS = "urn:oasis:names:tc:SAML:2.0:status:Success";
    private static final String POST = "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST";
    private static final int MAX_RESPONSE = 96 * 1024;

    record Verified(String subject, long sessionExpiresAt) {}

    static String request(String state, String audience, String callback, String destination, Instant now) throws Exception {
        String xml = "<samlp:AuthnRequest xmlns:samlp=\"" + PROTOCOL + "\" xmlns:saml=\"" + ASSERTION + "\""
                + " ID=\"_" + state + "\" Version=\"2.0\" IssueInstant=\"" + now
                + "\" Destination=\"" + xml(destination) + "\" AssertionConsumerServiceURL=\"" + xml(callback)
                + "\" ProtocolBinding=\"" + POST + "\"><saml:Issuer>" + xml(audience) + "</saml:Issuer></samlp:AuthnRequest>";
        var bytes = new ByteArrayOutputStream();
        var deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
        try (var out = new DeflaterOutputStream(bytes, deflater)) {
            out.write(xml.getBytes(StandardCharsets.UTF_8));
        } finally {
            deflater.end();
        }
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    static Verified verify(String encoded, PublicKey signingKey, String issuer, String audience,
                           String recipient, String state, Instant now) {
        try {
            require(encoded != null && encoded.length() <= MAX_RESPONSE);
            var factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            byte[] document = Base64.getDecoder().decode(encoded);
            var doc = factory.newDocumentBuilder().parse(new ByteArrayInputStream(document));
            var response = doc.getDocumentElement();
            String requestId = "_" + state;
            require(matches(response, PROTOCOL, "Response")
                    && recipient.equals(response.getAttribute("Destination"))
                    && requestId.equals(response.getAttribute("InResponseTo")));
            var status = one(response, PROTOCOL, "Status");
            require(SUCCESS.equals(one(status, PROTOCOL, "StatusCode").getAttribute("Value")));
            require(doc.getElementsByTagNameNS(ASSERTION, "Assertion").getLength() == 1);
            var assertion = one(response, ASSERTION, "Assertion");
            verifySignature(assertion, signingKey);
            require(issuer.equals(one(assertion, ASSERTION, "Issuer").getTextContent()));

            var subject = one(assertion, ASSERTION, "Subject");
            var identifier = one(subject, ASSERTION, "NameID");
            require(identifier.getElementsByTagName("*").getLength() == 0
                    && OidcBrowserLogin.validSubject(identifier.getTextContent()));
            var confirmation = one(subject, ASSERTION, "SubjectConfirmation");
            require(BEARER.equals(confirmation.getAttribute("Method")));
            var confirmationData = one(confirmation, ASSERTION, "SubjectConfirmationData");
            require(recipient.equals(confirmationData.getAttribute("Recipient"))
                    && requestId.equals(confirmationData.getAttribute("InResponseTo")));
            // Address is advisory in the bearer Web SSO profile. The controller may sit behind a proxy.

            var conditions = one(assertion, ASSERTION, "Conditions");
            verifyStart(conditions, now);
            verifyStart(confirmationData, now);
            Instant conditionsExpiry = Instant.parse(conditions.getAttribute("NotOnOrAfter"));
            Instant confirmationExpiry = Instant.parse(confirmationData.getAttribute("NotOnOrAfter"));
            require(conditionsExpiry.isAfter(now) && confirmationExpiry.isAfter(now));
            var audienceRestriction = one(conditions, ASSERTION, "AudienceRestriction");
            for (var node = conditions.getFirstChild(); node != null; node = node.getNextSibling()) {
                if (node instanceof Element element)
                    require(element == audienceRestriction || matches(element, ASSERTION, "OneTimeUse"));
            }
            require(audience.equals(one(audienceRestriction, ASSERTION, "Audience").getTextContent()));
            var authn = one(assertion, ASSERTION, "AuthnStatement");
            long sessionExpiresAt = Long.MAX_VALUE;
            if (authn.hasAttribute("SessionNotOnOrAfter")) {
                Instant expiry = Instant.parse(authn.getAttribute("SessionNotOnOrAfter"));
                require(expiry.isAfter(now));
                sessionExpiresAt = expiry.toEpochMilli();
            }
            return new Verified(identifier.getTextContent(), sessionExpiresAt);
        } catch (OidcBrowserLogin.Denied invalid) {
            throw invalid;
        } catch (Exception invalid) {
            throw new OidcBrowserLogin.Denied();
        }
    }

    private static void verifySignature(Element assertion, PublicKey key) throws Exception {
        String id = assertion.getAttribute("ID");
        require(id.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}"));
        var elements = assertion.getOwnerDocument().getElementsByTagName("*");
        var seen = new HashSet<String>();
        for (int i = 0; i < elements.getLength(); i++) {
            var e = (Element) elements.item(i);
            if (e.hasAttribute("ID")) require(seen.add(e.getAttribute("ID")));
        }
        var signatureNode = one(assertion, XMLSignature.XMLNS, "Signature");
        var context = new DOMValidateContext(key, signatureNode);
        context.setIdAttributeNS(assertion, null, "ID");
        context.setProperty("org.jcp.xml.dsig.secureValidation", Boolean.TRUE);
        var factory = XMLSignatureFactory.getInstance("DOM");
        var localResolver = factory.getURIDereferencer();
        context.setURIDereferencer((reference, signatureContext) -> {
            if (!("#" + id).equals(reference.getURI())) throw new javax.xml.crypto.URIReferenceException();
            return localResolver.dereference(reference, signatureContext);
        });
        var signature = factory.unmarshalXMLSignature(context);
        var info = signature.getSignedInfo();
        require(SignatureMethod.RSA_SHA256.equals(info.getSignatureMethod().getAlgorithm())
                && canonicalization(info.getCanonicalizationMethod().getAlgorithm())
                && info.getReferences().size() == 1);
        var ref = info.getReferences().getFirst();
        require(("#" + id).equals(ref.getURI()) && DigestMethod.SHA256.equals(ref.getDigestMethod().getAlgorithm())
                && ref.getTransforms().size() == 2
                && Transform.ENVELOPED.equals(ref.getTransforms().getFirst().getAlgorithm())
                && canonicalization(ref.getTransforms().getLast().getAlgorithm())
                && signature.validate(context));
    }

    private static boolean canonicalization(String algorithm) {
        return Set.of(CanonicalizationMethod.EXCLUSIVE, CanonicalizationMethod.INCLUSIVE).contains(algorithm);
    }

    private static void verifyStart(Element element, Instant now) {
        if (element.hasAttribute("NotBefore"))
            require(!Instant.parse(element.getAttribute("NotBefore")).isAfter(now.plusSeconds(30)));
    }

    private static boolean matches(Element element, String namespace, String name) {
        return namespace.equals(element.getNamespaceURI()) && name.equals(element.getLocalName());
    }

    private static Element one(Element parent, String namespace, String name) {
        Element found = null;
        for (var node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element element && matches(element, namespace, name)) {
                require(found == null);
                found = element;
            }
        }
        require(found != null);
        return found;
    }

    private static void require(boolean valid) {
        if (!valid) throw new OidcBrowserLogin.Denied();
    }

    private static String xml(String value) {
        return value.replace("&", "&amp;").replace("\"", "&quot;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
