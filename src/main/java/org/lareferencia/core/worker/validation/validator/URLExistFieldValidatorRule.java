/*
 *   Copyright (c) 2013-2022. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.worker.validation.validator;

import org.lareferencia.core.worker.validation.AbstractValidatorFieldContentRule;
import org.lareferencia.core.worker.validation.ValidatorRuleMeta;


import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.UnknownHostException;

/**
 * Validation rule that checks if URLs in a metadata field exist and are
 * accessible.
 * Performs HTTP HEAD requests to verify URL availability, following redirects
 * automatically.
 */
@ValidatorRuleMeta(
        category = "values",
        documentation = {
            @ValidatorRuleMeta.Documentation(language = "es",
                    usage = "Elegí el campo XOAI que contiene las URL. La comprobación se ejecuta desde el servidor mediante una petición HTTP HEAD y espera una respuesta 200. El diagnóstico identifica los enlaces mal formados y los errores de conexión.",
                    example = "Para dc.identifier.uri, probá un registro con dos enlaces. Con «Todos», un enlace que responde 200 y otro que responde 404 hacen fallar la regla."),
            @ValidatorRuleMeta.Documentation(language = "en",
                    usage = "Choose the XOAI field containing the URLs. The server issues an HTTP HEAD request and expects a 200 response. Diagnostics identify malformed links and connection errors.",
                    example = "For dc.identifier.uri, test a record with two links. With “All”, one link returning 200 and another returning 404 make the rule fail."),
            @ValidatorRuleMeta.Documentation(language = "pt",
                    usage = "Escolha o campo XOAI que contém os endereços a verificar. O servidor envia um pedido HTTP HEAD e espera uma resposta 200. O diagnóstico identifica ligações mal formadas e erros de ligação.",
                    example = "Para dc.identifier.uri, teste um registo com duas ligações. Com «Todas», uma ligação que devolva 200 e outra que devolva 404 fazem a regra falhar.")
        })
public class URLExistFieldValidatorRule extends AbstractValidatorFieldContentRule {

	/**
	 * Constructs a new URLExistFieldValidatorRule instance.
	 */
	public URLExistFieldValidatorRule() {
	}

	/**
	 * Checks if the specified URL exists and returns HTTP 200 OK status.
	 * Automatically follows HTTP redirects (301, 302, 303) to verify final
	 * destination.
	 *
	 * @param url the URL to check for existence
	 * @return true if the URL exists and is accessible (HTTP 200), false otherwise
	 * @throws MalformedURLException if the URL format is invalid
	 * @throws UnknownHostException  if the host cannot be resolved
	 * @throws IOException           if an I/O error occurs during connection
	 */
	private boolean exists(String url) throws MalformedURLException, UnknownHostException, IOException {

        HttpURLConnection connection = getConnection(new URL(url));
        try {
            int status = connection.getResponseCode();
            if (status == HttpURLConnection.HTTP_MOVED_TEMP || status == HttpURLConnection.HTTP_MOVED_PERM
                    || status == HttpURLConnection.HTTP_SEE_OTHER) {
                URL target = new URL(connection.getURL(), connection.getHeaderField("Location"));
                connection.disconnect();
                connection = getConnection(target);
                status = connection.getResponseCode();
            }
            return status == HttpURLConnection.HTTP_OK;
        } finally {
            connection.disconnect();
        }
    }

    private HttpURLConnection getConnection(URL url) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setRequestMethod("HEAD");
        connection.setInstanceFollowRedirects(true);
        connection.setConnectTimeout(connectTimeout);
        connection.setReadTimeout(readTimeout);
        return connection;
    }

    private final int connectTimeout = timeout("lareferencia.validation.url.connectTimeoutMillis", 5000);
    private final int readTimeout = timeout("lareferencia.validation.url.readTimeoutMillis", 10000);

    private static int timeout(String property, int fallback) {
        int millis = Integer.parseInt(System.getProperty(property, Integer.toString(fallback)));
        if (millis < 1) throw new IllegalArgumentException(property + " must be positive");
        return millis;
    }

	@Override
	public ContentValidatorResult validate(String content) {
        if (content == null) {
            return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.NULL_VALUE);
        }
        try {
            boolean available = exists(content);
            return ContentValidatorResult.diagnostic(available,
                    available ? ValidationDiagnostic.URL_AVAILABLE : ValidationDiagnostic.URL_UNAVAILABLE);
        } catch (MalformedURLException e) {
            return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.MALFORMED_URL);
        } catch (UnknownHostException e) {
            return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.UNKNOWN_HOST);
        } catch (IOException e) {
            return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.CONNECTION_ERROR);
        } catch (Exception e) {
            return ContentValidatorResult.diagnostic(false, ValidationDiagnostic.URL_CHECK_FAILED);
        }
	}

	@Override
	public String toString() {
		return "URLExistFieldValidatorRule [id=" + ruleId + ", field=" + getFieldname() + " , mandatory=" + mandatory
				+ ", quantifier=" + quantifier + "]";
	}

}
