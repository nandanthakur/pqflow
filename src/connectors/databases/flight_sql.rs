//! A server that speaks Arrow Flight SQL: the login, the client and the table's columns, whose
//! types are those of the rows the server sends. The client is `arrow-flight`'s, not the
//! library's driver, which carries on after a refused login.
//!
//! No filter is pushed down: the engines behind this protocol don't share a way to write or
//! compare values.

use super::{DatabaseType, Form, ServerUrl};

pub(super) const TYPE: DatabaseType = DatabaseType {
    name: "flight_sql",
    title: "Flight SQL",
    form: Form::Server {
        url: URL,
        #[cfg(feature = "flight_sql")]
        open: Some(|source, table, connection| {
            Box::pin(read::open(source, TYPE.name, table, connection))
        }),
        #[cfg(not(feature = "flight_sql"))]
        open: None,
    },
};

pub(super) const URL: ServerUrl = ServerUrl {
    schemes: &["https", "http"],
    default_port: 443,
    ssl_modes: &[],
    root_cert: true,
    web: true,
    cluster: false,
};

#[cfg(feature = "flight_sql")]
mod read {
    use crate::connectors::databases::shared::select::{
        self, Abilities, Column, LibraryError, Limit, Pool, Rows,
    };
    use crate::connectors::databases::Connection;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use arrow_flight::{FlightEndpoint, HandshakeRequest};
    use base64::prelude::{Engine, BASE64_STANDARD};
    use datafusion::arrow::datatypes::SchemaRef;
    use datafusion::catalog::TableProvider;
    use datafusion::error::{DataFusionError, Result};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::{stream, StreamExt, TryStreamExt};
    use std::error::Error;
    use std::sync::Arc;
    use std::time::Duration;
    use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
    use tonic::{Code, Request, Status};

    const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

    pub(super) async fn open(
        source: &str,
        kind: &str,
        name: &str,
        connection: &Connection,
    ) -> Result<Arc<dyn TableProvider>> {
        let label = select::label(source, kind, name);
        let mut secrets = Vec::new();
        let connected = Flight::connect(connection, &mut secrets).await;
        let connection = connection.clone();
        let clean = move |error: &str| match secrets.iter().any(|s| error.contains(s)) {
            true => "the server reported an error; it is not shown because its text contains \
                     the login"
                .to_string(),
            false => connection.explain(error),
        };
        let fail = |e: LibraryError| select::failure(&label, &clean(&e.to_string()));
        let flight = connected.map_err(fail)?;
        let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let from = name.split('.').map(quoted).collect::<Vec<_>>().join(".");
        let schema = flight
            .start(&format!("SELECT * FROM {from} WHERE 1 = 0"))
            .await
            .map_err(fail)?
            .0;
        let columns = schema
            .fields()
            .iter()
            .map(|field| Column {
                name: field.name().clone(),
                data_type: field.data_type().clone(),
                select: quoted(field.name()),
                filter: None,
            })
            .collect();
        Ok(select::provider(
            Box::new(flight),
            Box::new(clean),
            Box::new(|_, _| None),
            Abilities {
                limit: Limit::There,
                join_keys: false,
            },
            label,
            from,
            columns,
        ))
    }

    /// A client that sends the login with every request.
    #[derive(Clone)]
    struct Flight(FlightSqlServiceClient<Channel>);

    impl Flight {
        /// Adds what must never be shown to `secrets`.
        async fn connect(
            connection: &Connection,
            secrets: &mut Vec<String>,
        ) -> std::result::Result<Self, LibraryError> {
            let plain = connection.sslmode.as_deref() == Some("disable");
            let scheme = if plain { "http" } else { "https" };
            let url = format!("{scheme}://{}", connection.address());
            let mut endpoint = Endpoint::from_shared(url)?.connect_timeout(CONNECT_TIMEOUT);
            if !plain {
                let mut tls = ClientTlsConfig::new().with_native_roots();
                if let Some(path) = &connection.sslrootcert {
                    let pem = std::fs::read(path)
                        .map_err(|e| format!("reading the sslrootcert file: {e}"))?;
                    tls = tls.ca_certificate(Certificate::from_pem(pem));
                }
                endpoint = endpoint.tls_config(tls).map_err(|e| chain(&e))?;
            }
            let channel = endpoint
                .connect()
                .await
                .map_err(|e| format!("could not connect: {}", chain(&e)))?;
            // A message holds a batch, and gRPC's own limit is 4 MB.
            let mut service =
                FlightServiceClient::new(channel).max_decoding_message_size(usize::MAX);
            let authorization = match connection.user.as_str() {
                "" => None,
                user => {
                    let password = connection.password.as_deref().unwrap_or_default();
                    let login = BASE64_STANDARD.encode(format!("{user}:{password}"));
                    secrets.push(login.clone());
                    Some(log_in(&mut service, &format!("Basic {login}")).await?)
                }
            };
            let mut client = FlightSqlServiceClient::new_from_inner(service);
            if let Some(authorization) = authorization {
                secrets.extend(authorization.split_once(' ').map(|(_, s)| s.to_string()));
                client.set_header("authorization", authorization);
            }
            Ok(Self(client))
        }

        /// Runs a query, and returns with its columns once they are known.
        async fn start(
            &self,
            sql: &str,
        ) -> std::result::Result<(SchemaRef, SendableRecordBatchStream), LibraryError> {
            let mut client = self.0.clone();
            let info = client
                .execute(sql.to_string(), None)
                .await
                .map_err(described)?;
            let mut parts = info.endpoint.clone().into_iter();
            let mut first = match parts.next() {
                Some(part) => Some(self.clone().rows(part).await?),
                None => None,
            };
            let head = match &mut first {
                Some(rows) => rows.try_next().await.map_err(described)?,
                None => None,
            };
            let schema = match first.as_ref().and_then(|rows| rows.schema()) {
                Some(schema) => Arc::clone(schema),
                None => Arc::new(
                    info.try_decode_schema()
                        .map_err(|e| format!("the server sent no columns: {e}"))?,
                ),
            };
            let flight = self.clone();
            let rest = stream::iter(parts)
                .then(move |part| flight.clone().rows(part))
                .map_ok(|rows| rows.map_err(described))
                .try_flatten();
            let rows = stream::iter(head.map(Ok))
                .chain(stream::iter(first).flatten().map_err(described))
                .chain(rest)
                .map_err(DataFusionError::External);
            let rows = RecordBatchStreamAdapter::new(Arc::clone(&schema), rows);
            Ok((schema, Box::pin(rows)))
        }

        async fn rows(
            mut self,
            part: FlightEndpoint,
        ) -> std::result::Result<FlightRecordBatchStream, LibraryError> {
            let ticket = part
                .ticket
                .ok_or("the server sent a result without a ticket")?;
            self.0.do_get(ticket).await.map_err(|e| {
                let elsewhere = !part.location.is_empty();
                let hint = if elsewhere {
                    "\nThe server may keep these rows on another machine, which pqflow doesn't \
                     connect to"
                } else {
                    ""
                };
                format!("{}{hint}", described(e)).into()
            })
        }
    }

    impl Pool for Flight {
        fn query<'a>(&'a self, sql: &'a str) -> Rows<'a> {
            Box::pin(async move { Ok(self.start(sql).await?.1) })
        }
    }

    /// The `authorization` of every later request: the token the server gives for the login,
    /// or the login itself for a server that takes it as it is.
    async fn log_in(
        service: &mut FlightServiceClient<Channel>,
        login: &str,
    ) -> std::result::Result<String, LibraryError> {
        let mut request = Request::new(stream::iter([HandshakeRequest::default()]));
        request
            .metadata_mut()
            .insert("authorization", login.parse()?);
        let refused = |status: Status| match status.code() {
            Code::Unimplemented => Ok(login.to_string()),
            _ => Err(format!("the login failed: {}", reason(&status)).into()),
        };
        let response = match service.handshake(request).await {
            Ok(response) => response,
            Err(status) => return refused(status),
        };
        let token = response.metadata().get("authorization").cloned();
        // A refusal may come after the headers.
        let mut answers = response.into_inner();
        while let Some(answer) = answers.next().await {
            if let Err(status) = answer {
                return refused(status);
            }
        }
        Ok(match token {
            Some(token) => token.to_str()?.to_string(),
            None => login.to_string(),
        })
    }

    fn described(error: FlightError) -> LibraryError {
        match error {
            FlightError::Tonic(status) => reason(&status).into(),
            other => other.to_string().into(),
        }
    }

    fn reason(status: &Status) -> String {
        match (status.message(), status.source()) {
            ("", _) => status.code().description().to_string(),
            (_, Some(source)) => chain(source),
            (message, None) => message.to_string(),
        }
    }

    /// An error with its causes: tonic's own text is only "transport error".
    fn chain(error: &dyn Error) -> String {
        let mut text = error.to_string();
        let mut cause = error.source();
        while let Some(error) = cause {
            text.push_str(&format!(": {error}"));
            cause = error.source();
        }
        text
    }
}
