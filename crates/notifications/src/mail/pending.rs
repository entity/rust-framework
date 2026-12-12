use std::any::type_name;
use std::fmt;
use std::future::IntoFuture;
use std::panic::Location;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

use super::fake::{Built, Delivery};
use super::message::Envelope;
use super::transport::Mailer;
use super::{Attachment, Email, MailManager, Mailable, Recipients, SentMessage};
use crate::Result;
use crate::context::{Context, Internals};
use crate::foundation::shutdown::Background;
use crate::foundation::telemetry::MAIL_TARGET;
use crate::queue::{Attempt, Job, JobOptions, Placement, delivery};
use crate::time::Moment;
use crate::time::MomentInternals as _;

/// The recipients and mailer of an email that is waiting for its mailable.
///
/// Start one with [`mail::to`](super::to) or [`mail::mailer`](super::mailer), then pass a
/// [`Mailable`] to [`send`](Self::send), [`queue`](Self::queue), or
/// [`send_background`](Self::send_background).
#[must_use = "an email is sent only by `send`, `queue`, or `send_background`"]
#[derive(Debug)]
pub struct PendingMail {
    mailer: Option<String>,
    envelope: Envelope,
}

impl PendingMail {
    pub(super) fn new() -> Self {
        Self {
            mailer: None,
            envelope: Envelope::default(),
        }
    }

    /// Add recipients to the email's `To` header.
    pub fn to(mut self, recipients: impl Recipients) -> Self {
        self.envelope.to.extend(recipients.into_addresses());
        self
    }

    /// Add recipients to the email's `Cc` header.
    pub fn cc(mut self, recipients: impl Recipients) -> Self {
        self.envelope.cc.extend(recipients.into_addresses());
        self
    }

    /// Add blind carbon copy recipients, which other recipients don't see.
    pub fn bcc(mut self, recipients: impl Recipients) -> Self {
        self.envelope.bcc.extend(recipients.into_addresses());
        self
    }

    /// Send through the named mailer instead of the default mailer.
    ///
    /// If no mailer has this name, the send fails.
    pub fn mailer(mut self, name: impl Into<String>) -> Self {
        self.mailer = Some(name.into());
        self
    }

    /// Send the mailable now and wait for the provider to accept it.
    ///
    /// ```no_run
    /// use laravel::mail::{self, Message};
    ///
    /// # async fn example() -> laravel::Result<()> {
    /// let sent = mail::to("taylor@laravel.com").send(Message::new().text("Hi")).await?;
    /// let provider_id = sent.id();
    /// # Ok(()) }
    /// ```
    ///
    /// Awaiting the returned [`PendingSend`] builds and renders the mailable, calls the
    /// transport, and returns the provider's [`SentMessage`]. The send doesn't wait for a
    /// database transaction to commit. If you drop the `PendingSend` without awaiting it, nothing
    /// is sent.
    ///
    /// # Errors
    ///
    /// Awaiting fails when the mailable can't be built or rendered, the email has no recipients,
    /// the mailer isn't defined, or the transport fails.
    ///
    /// # Panics
    ///
    /// Awaiting panics outside an application context.
    #[track_caller]
    pub fn send<M: Mailable>(self, mailable: M) -> PendingSend<M> {
        PendingSend {
            mail: self,
            mailable,
            caller: Location::caller(),
        }
    }

    /// Queue the mailable for a worker to send, with retries when the provider fails.
    ///
    /// ```no_run
    /// use laravel::mail::{self, Message};
    /// use laravel::time::ToSpan;
    ///
    /// # async fn example() -> laravel::Result<()> {
    /// mail::to("taylor@laravel.com")
    ///     .queue(Message::new().text("Hi"))
    ///     .delay(10.minutes())
    ///     .on_queue("mail")
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Awaiting the returned [`PendingQueue`] renders the email and dispatches a delivery job
    /// that holds it, encrypted with the application key. A worker decrypts the email with the
    /// current key or a previous key. Like other jobs, the delivery job waits for the current
    /// database transaction to commit.
    ///
    /// The job makes up to three attempts. The second attempt runs ten seconds after the first,
    /// and the third runs a minute after the second. When the provider rejects the email
    /// permanently, such as with a `422` response, the job fails without another attempt.
    ///
    /// # Errors
    ///
    /// Awaiting fails when the mailable can't be built or rendered, the email has no recipients,
    /// the mailer or queue connection isn't defined, the application has no key, or the job can't
    /// be dispatched.
    ///
    /// # Panics
    ///
    /// Awaiting panics outside an application context.
    #[track_caller]
    pub fn queue<M: Mailable>(self, mailable: M) -> PendingQueue<M> {
        PendingQueue {
            mail: self,
            mailable,
            placement: Placement::default(),
            caller: Location::caller(),
        }
    }

    /// Send the mailable in the background, without waiting for the provider.
    ///
    /// ```no_run
    /// use laravel::mail::{self, Message};
    ///
    /// # fn example() -> laravel::Result<()> {
    /// mail::to("taylor@laravel.com").send_background(Message::new().text("Hi"))?;
    /// # Ok(()) }
    /// ```
    ///
    /// `send_background` builds and renders the mailable before it returns. The transport then
    /// runs in a background task that keeps the caller's context and tracing span, and the
    /// application's error handler reports any error from the transport.
    ///
    /// Inside a database transaction, the send waits for the commit, and a rollback discards it.
    /// Shutdown waits for background sends until its deadline. A background send isn't retried,
    /// so use [`queue`](Self::queue) for email that must arrive.
    ///
    /// # Errors
    ///
    /// Fails when the mailable can't be built or rendered, the email has no recipients, the mailer
    /// isn't defined, there's no Tokio runtime, or the application is shutting down. Errors from
    /// the transport go to the error handler instead.
    ///
    /// # Panics
    ///
    /// Panics outside an application context.
    #[track_caller]
    pub fn send_background<M: Mailable>(self, mailable: M) -> Result<()> {
        let context = Context::expect_for("laravel::mail::send_background()", Location::caller());
        let rendered = self.render(&context, mailable)?;
        let fakes = Arc::clone(&MailManager::of(&context).fakes);

        let start = move |admission: fn(&Context) -> Option<Background>| -> Result<()> {
            let (runtime, work) = crate::task::admit(&context, admission, "background mail")?;
            if let Some(recording) = fakes.active() {
                recording.record(
                    rendered.mailable,
                    rendered.mailer.name.to_string(),
                    rendered.email,
                    Delivery::Sent,
                );
                return Ok(());
            }

            crate::task::run_background(context, &runtime, work, async move {
                rendered.mailer.deliver(rendered.email).await.map(drop)
            });
            Ok(())
        };

        #[cfg(feature = "database")]
        if let Some(frame) = crate::db::callbacks::current() {
            return crate::db::callbacks::defer_sync(frame, move || start(Context::committed_work));
        }
        start(Context::background)
    }
}

impl PendingMail {
    /// Build and render the mailable for this envelope's recipients and mailer, which needs at
    /// least one recipient.
    pub(crate) fn render<M: Mailable>(self, context: &Context, mailable: M) -> Result<Rendered> {
        let manager = MailManager::of(context);
        let mailer = manager
            .mailer(self.mailer.as_deref().unwrap_or(&manager.default))?
            .clone();
        let email = render(context, &mailable, self.envelope)?;
        if email.recipient_count() == 0 {
            return Err(crate::error::fail("the email has no recipients"));
        }

        Ok(Rendered {
            mailer,
            mailable: Built::new(mailable),
            email,
        })
    }
}

/// A mailable that is sent when you await it.
///
/// [`PendingMail::send`] returns it and describes what awaiting it does.
#[must_use = "an email is sent only when awaited"]
pub struct PendingSend<M> {
    mail: PendingMail,
    mailable: M,
    caller: &'static Location<'static>,
}

impl<M> fmt::Debug for PendingSend<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingSend")
            .field("mail", &self.mail)
            .field("mailable", &type_name::<M>())
            .finish()
    }
}

impl<M: Mailable> IntoFuture for PendingSend<M> {
    type Output = Result<SentMessage>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let context = Context::expect_for("laravel::mail::send()", self.caller);

            self.mail.render(&context, self.mailable)?.send(&context).await
        })
    }
}

/// A mailable that is queued when you await it.
///
/// [`PendingMail::queue`] returns it and describes the delivery job. Before you await it, you may
/// choose the queue connection, the queue, and a delay.
#[must_use = "an email is queued only when awaited"]
pub struct PendingQueue<M> {
    mail: PendingMail,
    mailable: M,
    placement: Placement,
    caller: &'static Location<'static>,
}

impl<M> PendingQueue<M> {
    /// Dispatch the delivery job to this queue connection instead of `MAIL_QUEUE_CONNECTION`.
    pub fn on_connection(mut self, connection: impl Into<String>) -> Self {
        self.placement.connection = Some(connection.into());
        self
    }

    /// Dispatch the delivery job to this queue instead of `MAIL_QUEUE`.
    pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
        self.placement.queue = Some(queue.into());
        self
    }

    /// Delay the send by a span, such as `10.minutes()`, or until a timestamp.
    pub fn delay(mut self, delay: impl Into<Moment>) -> Self {
        self.placement.delay = Some(delay.into());
        self
    }
}

impl<M> fmt::Debug for PendingQueue<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingQueue")
            .field("mail", &self.mail)
            .field("mailable", &type_name::<M>())
            .field("placement", &self.placement)
            .finish()
    }
}

impl<M: Mailable> IntoFuture for PendingQueue<M> {
    type Output = Result<()>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let context = Context::expect_for("laravel::mail::queue()", self.caller);

            self.mail
                .render(&context, self.mailable)?
                .queue(&context, &self.placement, None)
                .await
        })
    }
}

/// A rendered email and the mailer that sends it.
#[derive(Debug)]
pub struct Rendered {
    mailer: Mailer,
    pub(crate) mailable: Built,
    pub(crate) email: Email,
}

impl Rendered {
    /// Send the email through its mailer now, or record it in the active fake.
    pub(crate) async fn send(self, context: &Context) -> Result<SentMessage> {
        if let Some(recording) = MailManager::of(context).fakes.active() {
            Attachment::read_files(&self.email.attachments).await?;
            recording.record(self.mailable, self.mailer.name.to_string(), self.email, Delivery::Sent);
            return Ok(SentMessage::default());
        }

        self.mailer.deliver(self.email).await
    }

    /// Dispatch a delivery job for the email, shown as `display_name` or else the mailable's type,
    /// or record it in the active fake once the current transaction commits.
    pub(crate) async fn queue(
        self,
        context: &Context,
        placement: &Placement,
        display_name: Option<&'static str>,
    ) -> Result<()> {
        let (connection, queue) = queue_placement(context, placement)?;
        let display_name = display_name.unwrap_or(self.mailable.name());
        let mailer = self.mailer.name.to_string();

        if let Some(recording) = MailManager::of(context).fakes.active() {
            // No worker runs under the fake, so the caller learns now that the worker's send would fail...
            Attachment::read_files(&self.email.attachments).await?;
            let delay = placement.delay.map_or(Duration::ZERO, |delay| delay.remaining());
            let record = move || async move {
                let delivery = Delivery::Queued {
                    connection,
                    queue,
                    delay,
                };
                recording.record(self.mailable, mailer, self.email, delivery);
                Ok(())
            };
            return crate::queue::after_commit(record).await;
        }

        let job = Deliver {
            mailer,
            email: self.email.encrypt()?,
        };
        delivery::dispatch(job, Some(display_name), connection, queue, placement.delay).await
    }
}

/// The connection and queue, after `MAIL_QUEUE_CONNECTION`, `MAIL_QUEUE`, and the queue defaults
/// apply.
pub(crate) fn queue_placement(context: &Context, placement: &Placement) -> Result<(String, String)> {
    let config = &context.config().mail;

    placement.resolve(
        context.services(),
        config.queue_connection.as_deref(),
        config.queue.as_deref(),
    )
}

/// Build and render a mailable in a `mail.render` span.
pub(super) fn render<M: Mailable>(context: &Context, mailable: &M, envelope: Envelope) -> Result<Email> {
    let id = crate::str::uuid7().to_string();
    let span = tracing::debug_span!(
        target: MAIL_TARGET,
        "mail",
        otel.name = "mail.render",
        sentry.name = "mail.render",
        sentry.op = "mail.render",
        otel.status_code = tracing::field::Empty,
        mail.mailable = type_name::<M>(),
        mail.message.id = %id,
    );
    let _rendering = span.enter();

    let email = mailable
        .build()
        .and_then(|message| message.render(envelope, id, &context.config().mail.from));
    if let Err(error) = &email {
        crate::foundation::telemetry::fail(&span, error);
    }

    email
}

/// The queued job that sends an encrypted email through a named mailer.
#[derive(Debug, Serialize, Deserialize)]
pub struct Deliver {
    pub mailer: String,
    pub email: String,
}

crate::queue::__queueable::serde_queueable!(Deliver);

impl Job for Deliver {
    const NAME: &'static str = "laravel.mail.deliver.v1";

    fn options() -> JobOptions {
        delivery::options()
    }

    async fn handle(self, attempt: &Attempt) -> Result<()> {
        let email = Email::decrypt(&self.email)?;
        let manager = MailManager::of(&Context::expect("laravel::mail delivery"));

        delivery::settle(attempt, manager.mailer(&self.mailer)?.deliver(email).await)
    }
}

inventory::submit! { crate::queue::__Registration::new::<Deliver>() }

/// Decrypt a queued email sealed by [`Deliver`], using the current key or a previous key.
///
/// # Errors
///
/// Fails when the payload can't be decrypted or deserialized.
pub fn decrypt(payload: &str) -> Result<Email> {
    Email::decrypt(payload)
}
