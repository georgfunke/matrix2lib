//#![recursion_limit = "256"]

use bon::builder;
use chksum_hash_md5 as md5;
use futures_util::stream::StreamExt;
use getrandom::SysRng;
use getrandom::rand_core::{Rng, UnwrapErr};
use matrix_sdk::{
    Client, //Error, LoopCtrl,
    attachment::AttachmentConfig,
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    ruma::api::client::room::create_room::v3::Request as CreateRoomRequest,
    ruma::{
        EventId, OwnedEventId, OwnedRoomAliasId, OwnedRoomId, OwnedRoomOrAliasId, OwnedUserId,
        RoomAliasId, RoomId, RoomOrAliasId, UserId,
    },
    ruma::{api::client::filter::FilterDefinition, events::room::message::RoomMessageEventContent},
};
//use mime_guess::MimeGuess;
use serde::{Deserialize, Serialize};
use std::process::exit;
use std::{
    io,
    io::Write,
    path::{Path, PathBuf},
};
use tokio::fs;
use tokio::time::{Duration, sleep};

use matrix_sdk::{
    encryption::verification::{
        Emoji, SasState, SasVerification, Verification, VerificationRequest,
        VerificationRequestState, format_emojis,
    },
    ruma::events::{
        key::verification::request::ToDeviceKeyVerificationRequestEvent,
        room::message::{
            MessageType, OriginalSyncRoomMessageEvent, Relation, SyncRoomMessageEvent,
            TextMessageEventContent,
        },
    },
};
// redact old messages
use html2text::from_read;
use jiff::{Timestamp, ZonedDateTime, tz::TimeZone};
use matrix_sdk::ruma::MxcUri;
use matrix_sdk::{
    Room,
    room::MessagesOptions,
    ruma::{
        OwnedMxcUri,
        api::Direction,
        events::{
            AnyMessageLikeEventContent, AnySyncMessageLikeEvent, AnySyncTimelineEvent,
            relation::RelationType, room::MediaSource,
        },
    },
};
use reqwest::Client as RClient;

//check roomname
use matrix_sdk::utils::is_room_alias_format_valid;

// change room version
use matrix_sdk::ruma::{
    RoomVersionId, api::client::room::upgrade_room::v3::Request as UpgradeRoomRequest,
};

use matrix_sdk::RoomMemberships;
use matrix_sdk::room::RoomMemberRole;
use matrix_sdk::ruma::api::error::ErrorKind;

//custom     error
use anyhow::anyhow;

//edit messages
use matrix_sdk::{
    room::edit::EditedContent, ruma::events::room::message::RoomMessageEventContentWithoutRelation,
};

// search messages
use matrix_sdk::ruma::UInt;
use matrix_sdk::ruma::uint;
use matrix_sdk::ruma::{api::client::filter::RoomEventFilter, assign};

// colored print
use colored_print::{ceprintln, cformat, cprint, cprintln};

//reply
use matrix_sdk::room::reply::{EnforceThread, Reply};
use matrix_sdk::ruma::events::room::message::AddMentions;
//react
use matrix_sdk::ruma::events::{reaction::ReactionEventContent, relation::Annotation};

// spinner
use tokio::time::interval;

// slim sync
use matrix_sdk::ruma::api::client::sync::sync_events::v3::Filter;

// download
use matrix_sdk::deserialized_responses::TimelineEventKind;
use matrix_sdk::media::{MediaFormat, MediaRequestParameters};

// send datei delayed
use matrix_sdk::{
    //attachment::{AttachmentInfo, BaseFileInfo, BaseImageInfo, BaseAudioInfo},
    ruma::events::room::message::{
        AudioInfo, AudioMessageEventContent, FileInfo, FileMessageEventContent,
        ImageMessageEventContent, VideoInfo, VideoMessageEventContent,
    },
};

// send datei mit text delayed
use matrix_sdk::{
    //attachment::{AttachmentInfo, BaseAudioInfo, BaseFileInfo, BaseImageInfo, BaseVideoInfo},
    ruma::events::room::ImageInfo,
};

// list delays
use matrix_sdk::ruma::api::client::delayed_events::get_all_delayed_events;

// cancel delay
use matrix_sdk::ruma::api::client::delayed_events::update_delayed_event;

#[derive(Clone, Copy)]
pub enum TextFormat {
    Plain,
    Markdown,
    Html,
}

/// The data needed to re-build a client.
#[derive(Debug, Serialize, Deserialize)]
struct ClientSession {
    /// The URL of the homeserver of the user.
    homeserver: String,

    /// The path of the database.
    db_path: PathBuf,

    /// The passphrase of the database.
    passphrase: String,
}

/// The full session to persist.
#[derive(Debug, Serialize, Deserialize)]
struct FullSession {
    /// The data to re-build the client.
    client_session: ClientSession,

    /// The Matrix user session.
    user_session: MatrixSession,

    /// The latest sync token.
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_token: Option<String>,
}

/*
fn print_type_of<T>(_: &T) {
    cprintln!("{}",std::any::type_name::<T>())
}
*/

// Validation function for room name format
pub fn is_valid_alias_room_name(name: &str) -> bool {
    is_room_alias_format_valid(name.to_string())
}

// validation function for username format
pub fn is_valid_username(username: &str) -> bool {
    UserId::parse(username).is_ok()
}

/// Extract the mxc:// URI from a MediaSource (plain or encrypted file).
// Bulk redact
fn mxc_of(source: &MediaSource) -> Option<OwnedMxcUri> {
    match source {
        MediaSource::Plain(uri) => Some(uri.clone()),
        MediaSource::Encrypted(file) => Some(file.url.clone()),
    }
}

/// MXC URI from a `MediaSource` — `Plain` directly, `Encrypted` via `file.url`.
//Find a message
fn media_uri(source: &MediaSource) -> String {
    match source {
        MediaSource::Plain(uri) => uri.to_string(),
        MediaSource::Encrypted(file) => file.url.to_string(),
    }
}

/// Server-side media delete — homeserver admin API, not in matrix-sdk.
/// tuwunel (conduwuit fork): POST /_tuwunel/admin/media/delete
/// Requires an admin access token on that homeserver.
async fn delete_media(
    http: &reqwest::Client,
    homeserver_url: &str,
    mxc: &MxcUri,
) -> reqwest::Result<()> {
    let Ok((server_name, media_id)) = mxc.parts() else {
        return Ok(());
    };

    http.post(format!(
        "{homeserver_url}/_synapse/admin/v1/media/{server_name}/{media_id}"
    ))
    .bearer_auth("m!t0402bz3d@uz05m@r!@080808S@m")
    .send()
    .await?;
    Ok(())
}

async fn to_room_id<'a>(
    client: &'a Client,
    owned: &'a OwnedRoomOrAliasId,
) -> anyhow::Result<OwnedRoomId> {
    let room_or_alias: &RoomOrAliasId = owned.as_ref();
    match <&RoomId>::try_from(room_or_alias) {
        Ok(room_id) => Ok(room_id.to_owned()),
        Err(alias) => Ok(client.resolve_room_alias(alias).await?.room_id),
    }
}

async fn user_exists(client: &Client, user_id: &UserId) -> anyhow::Result<bool> {
    match client.account().fetch_user_profile_of(user_id).await {
        Ok(_) => Ok(true),
        Err(e) if e.client_api_error_kind() == Some(&ErrorKind::NotFound) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

async fn event_exists(mroom: Room, event_id: &EventId) -> anyhow::Result<bool> {
    match mroom.event(event_id, None).await {
        Ok(_) => Ok(true),
        Err(e) => Err(e.into()),
    }
}

async fn check_user(user: Option<String>, client: &Client) -> Option<OwnedUserId> {
    let user = user?; // None → None
    let userid = match UserId::parse(&user) {
        Ok(userid) => userid,
        Err(e) => {
            ceprintln!("%r:Fehlerhafter Benutzername (UserID): {e}");
            return None;
        }
    };

    match user_exists(client, &userid).await {
        Ok(true) => Some(userid),
        Ok(false) => {
            ceprintln!("%r:User '{userid}' doesn't exist");
            None
        }
        Err(e) => {
            ceprintln!("%r:Failed to check user '{userid}': {e}");
            None
        }
    }
}


// Usage:
//let rooms = with_spinner("Syncing…", client.sync_once(SyncSettings::default())).await?;
async fn with_spinner<F, T>(label: &str, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    let label = label.to_owned();
    let spinner = tokio::spawn(async move {
        let frames = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
        let mut i = 0;
        let mut tick = interval(Duration::from_millis(80));
        loop {
            tick.tick().await;
            print!("\r{} {label}", frames[i % frames.len()]);
            io::stdout().flush().ok();
            i += 1;
        }
    });

    let result = fut.await;

    spinner.abort();
    print!("\r\x1b[2K"); // clear the line
    io::stdout().flush().ok();
    result
}

async fn send_media_delayed(
    client: &Client,
    room: &Room,
    filename: &str,
    caption: &str, // Inline-Text unter der Datei
    data: Vec<u8>,
    delay: Duration,
) -> anyhow::Result<String> {
    let mime = mime_guess::from_path(filename).first_or_octet_stream();
    //let encrypted = room.latest_encryption_state().await?.is_encrypted();

    // 1. Upload — jetzt, nicht verzögert
    let source: MediaSource = if room.latest_encryption_state().await?.is_encrypted() {
        let mut cursor = std::io::Cursor::new(&data);
        let file = client.upload_encrypted_file(&mut cursor).await?;
        MediaSource::Encrypted(Box::new(file))
    } else {
        let res = client.media().upload(&mime, data.clone(), None).await?;
        MediaSource::Plain(res.content_uri) // <-- hier wrappen
    };
    // 2. Msgtype je nach MIME — body = Caption, filename = Dateiname
    // 3. MessageType je nach MIME-Top-Level-Type, mit Caption (body) + filename
    let msgtype: MessageType = match mime.type_() {
        mime::IMAGE => {
            let info = assign!(ImageInfo::new(), {
                mimetype: Some(mime.essence_str().to_owned()),
                size: Some((data.len() as u32).into()),
            });
            MessageType::Image(assign!(
                ImageMessageEventContent::new(caption.to_owned(), source),
                {
                    filename: Some(filename.to_owned()),
                    info: Some(Box::new(info)),
                }
            ))
        }
        mime::VIDEO => {
            let info = assign!(VideoInfo::new(), {
                mimetype: Some(mime.essence_str().to_owned()),
                size: Some((data.len() as u32).into()),
            });
            MessageType::Video(assign!(
                VideoMessageEventContent::new(caption.to_owned(), source),
                {
                    filename: Some(filename.to_owned()),
                    info: Some(Box::new(info)),
                }
            ))
        }
        mime::AUDIO => {
            let info = assign!(AudioInfo::new(), {
                mimetype: Some(mime.essence_str().to_owned()),
                size: Some((data.len() as u32).into()),
            });
            MessageType::Audio(assign!(
                AudioMessageEventContent::new(caption.to_owned(), source),
                {
                    filename: Some(filename.to_owned()),
                    info: Some(Box::new(info)),
                }
            ))
        }
        _ => {
            let info = assign!(FileInfo::new(), {
                mimetype: Some(mime.essence_str().to_owned()),
                size: Some((data.len() as u32).into()),
            });
            MessageType::File(assign!(
                FileMessageEventContent::new(caption.to_owned(), source),
                {
                    filename: Some(filename.to_owned()),
                    info: Some(Box::new(info)),
                }
            ))
        }
    };
    // 3. Verzögert senden
    let response = room
        .send_raw("m.room.message", serde_json::to_value(msgtype)?)
        .into_delayed(delay)
        .await?;

    Ok(response.delay_id)
}

#[builder]
pub async fn aktion_send(
    event_type: &str,
    #[builder(into)] homeserver: String,
    #[builder(into)] username: String,
    #[builder(into)] password: String,
    #[builder(into)] room: String,
    #[builder(into)] nachricht: Option<String>,
    #[builder(into)] text_type: Option<String>,
    #[builder(into)] datei: Option<String>,
    #[builder(into)] message_id: Option<String>,
    typing: Option<bool>,
) -> anyhow::Result<Option<OwnedEventId>> {
    let typing = typing.unwrap_or(true);
    let digest_source = format!("{}:{}", homeserver.clone(), username.clone());
    let digest = md5::hash(digest_source).to_hex_lowercase();
    let data_dir = match dirs::data_dir() {
        Some(dir) => dir.join("persist_session"),
        None => PathBuf::from("~/persist_session"),
    };
    let session_file = data_dir.join(digest);

    let (client, _sync_token) = if session_file.exists() {
        match restore_session(&session_file).await {
            Ok((client, token)) => (client, token), // must return the tuple too
            Err(e) => return Err(e),
        }
    } else {
        match login(
            &data_dir,
            &session_file,
            username.clone(),
            password,
            homeserver.clone(),
        )
        .await
        {
            Ok(client) => (client, None),
            Err(e) => return Err(e),
        }
    };

    let client2 = client.clone();
    //let client3 = client.clone();
    let room_alias_id = match RoomOrAliasId::parse(room.clone()) {
        Ok(response) => response,
        Err(e) => return Err(e.into()),
    };
    let room_id = to_room_id(&client2, &room_alias_id).await?;
    let mut counter = 0;
    let mroom = loop {
        match client2.join_room_by_id(&room_id).await {
            Ok(response) => {
                break response;
            }
            Err(..) => {
                counter += 1;
                let block_time = Duration::from_millis(5000);

                sleep(block_time).await;
                if counter == 600 {
                    return Err(anyhow!("Homeserver antwortet nicht"));
                };
            }
        };
    };
    if typing {
        mroom.typing_notice(true).await?;
    }
    let resultat = match event_type {
        "reply" => {
            let original_event_id: OwnedEventId = message_id.clone().unwrap().try_into()?;
            let exists = event_exists(mroom.clone(), &original_event_id)
                .await
                .map_err(|e| {
                    ceprintln!("%r:Failed to check event: {e}");
                    e
                })?;
            if !exists {
                return Err(anyhow!("Event '{original_event_id}' not found"));
            }

            // Reply without a timeline

            let html = nachricht.clone().unwrap();
            let plain = from_read(html.as_bytes(), 80).unwrap();
            let reply_event = match text_type.unwrap().as_str() {
                "plain" => {
                    mroom
                        .make_reply_event(
                            RoomMessageEventContentWithoutRelation::text_plain(
                                nachricht.clone().unwrap(),
                            ),
                            Reply {
                                event_id: original_event_id.to_owned(),
                                enforce_thread: EnforceThread::Unthreaded,
                                add_mentions: AddMentions::Yes,
                            },
                        )
                        .await?
                }
                "markdown" => {
                    mroom
                        .make_reply_event(
                            RoomMessageEventContentWithoutRelation::text_markdown(
                                nachricht.clone().unwrap(),
                            ),
                            Reply {
                                event_id: original_event_id.to_owned(),
                                enforce_thread: EnforceThread::Unthreaded,
                                add_mentions: AddMentions::Yes,
                            },
                        )
                        .await?
                }
                "html" => {
                    mroom
                        .make_reply_event(
                            RoomMessageEventContentWithoutRelation::text_html(
                                plain,
                                nachricht.clone().unwrap(),
                            ),
                            Reply {
                                event_id: original_event_id.to_owned(),
                                enforce_thread: EnforceThread::Unthreaded,
                                add_mentions: AddMentions::Yes,
                            },
                        )
                        .await?
                }
                other => return Err(anyhow!("Unbekanntes Format: {other}")),
            };

            let result = mroom.send(reply_event).await?;
            let event_id: &OwnedEventId = &result.response.event_id;
            event_id.clone()
        }

        "text" => {
            let html = nachricht.clone().unwrap();
            let plain = from_read(html.as_bytes(), 80).unwrap();
            let content = match text_type.unwrap().as_str() {
                "plain" => RoomMessageEventContent::text_plain(nachricht.unwrap()),
                "markdown" => RoomMessageEventContent::text_markdown(nachricht.unwrap()),
                "html" => RoomMessageEventContent::text_html(plain, nachricht.unwrap()),
                other => return Err(anyhow!("Unbekanntes Format: {other}")),
            };
            let result = mroom.send(content).await?;
            let event_id: &OwnedEventId = &result.response.event_id;

            event_id.clone()
        }
        "notiz" => {
            let html = nachricht.clone().unwrap();
            let plain = from_read(html.as_bytes(), 80).unwrap();
            let content = match text_type.unwrap().as_str() {
                "plain" => RoomMessageEventContent::notice_plain(nachricht.unwrap()),
                "markdown" => RoomMessageEventContent::notice_markdown(nachricht.unwrap()),
                "html" => RoomMessageEventContent::notice_html(plain, nachricht.unwrap()),
                other => return Err(anyhow!("Unbekanntes Format: {other}")),
            };
            let result = mroom.send(content).await?;
            let event_id: &OwnedEventId = &result.response.event_id;
            event_id.clone()
        }
        "edit" => {
            let event_id: OwnedEventId = message_id.clone().unwrap().try_into()?;
            let exists = event_exists(mroom.clone(), &event_id).await.map_err(|e| {
                ceprintln!("%r:Failed to check event: {e}");
                e
            })?;
            if !exists {
                return Err(anyhow!("Event '{event_id}' not found"));
            }
            let html = nachricht.clone().unwrap();
            let plain = from_read(html.as_bytes(), 80).unwrap();
            let edit_event = match text_type.unwrap().as_str() {
                "plain" => {
                    mroom
                        .make_edit_event(
                            &event_id,
                            EditedContent::RoomMessage(
                                RoomMessageEventContentWithoutRelation::text_plain(
                                    nachricht.clone().unwrap(),
                                ),
                            ),
                        )
                        .await?
                }
                "markdown" => {
                    mroom
                        .make_edit_event(
                            &event_id,
                            EditedContent::RoomMessage(
                                RoomMessageEventContentWithoutRelation::text_markdown(
                                    nachricht.clone().unwrap(),
                                ),
                            ),
                        )
                        .await?
                }
                "html" => {
                    mroom
                        .make_edit_event(
                            &event_id,
                            EditedContent::RoomMessage(
                                RoomMessageEventContentWithoutRelation::text_html(
                                    plain,
                                    nachricht.clone().unwrap(),
                                ),
                            ),
                        )
                        .await?
                }
                other => return Err(anyhow!("Unbekanntes Format: {other}")),
            };
            let result = mroom.send(edit_event).await?;
            let event_id: &OwnedEventId = &result.response.event_id;
            event_id.clone()
        }
        "datei" => {
            let datei2 = fs::read(datei.clone().unwrap()).await?;
            let guess = mime_guess::from_path(datei.clone().unwrap()).first_or_octet_stream();
            let result = mroom
                .send_attachment(
                    datei.unwrap(),
                    &guess,
                    datei2,
                    AttachmentConfig::new().caption(Some(TextMessageEventContent::plain(
                        nachricht.clone().unwrap(),
                    ))),
                )
                .await?;
            let event_id: &OwnedEventId = &result.event_id;
            event_id.clone()
        }
        "react" => {
            let event_id: OwnedEventId = message_id.clone().unwrap().try_into()?;
            let exists = event_exists(mroom.clone(), &event_id).await.map_err(|e| {
                ceprintln!("%r:Failed to check event: {e}");
                e
            })?;

            if !exists {
                return Err(anyhow!("Event '{event_id}' not found"));
            }
            let reaction = ReactionEventContent::new(Annotation::new(
                event_id.to_owned(),
                nachricht.clone().unwrap().to_owned(),
            ));
            let result = mroom.send(reaction).await?;
            let event_id: &OwnedEventId = &result.response.event_id;
            event_id.clone()
        }
        &_ => todo!(),
    };
    mroom.typing_notice(false).await?;
    Ok(Some(resultat))
}

#[builder]
pub async fn aktion(
    event_type: &str,
    #[builder(into)] homeserver: String,
    #[builder(into)] username: String,
    #[builder(into)] password: String,
    #[builder(into)] room: String,
    #[builder(into)] message_id: Option<String>,
    #[builder(into)] delay_id: Option<String>,
    #[builder(into)] nachricht: Option<String>,
    #[builder(into)] datei: Option<String>,
    #[builder(into)] raum: Option<String>,
    #[builder(into)] user: Option<String>,
    #[builder(into)] grund: Option<String>,
    #[builder(into)] set_alias: Option<String>,
    #[builder(into)] remove_alias: Option<String>,
    #[builder(into)] text_type: Option<String>,
    level: Option<i32>,
    room_version: Option<i8>,
    fetch_count: Option<u64>,
    max_age_days: Option<i64>,
    delay: Option<i64>,
    typing: Option<bool>,
) -> anyhow::Result<Vec<String>> {
    let typing = typing.unwrap_or(true);
    let digest_source = format!("{}:{}", homeserver.clone(), username.clone());
    let digest = md5::hash(digest_source).to_hex_lowercase();
    let data_dir = match dirs::data_dir() {
        Some(dir) => dir.join("persist_session"),
        None => PathBuf::from("~/persist_session"),
    };
    let session_file = data_dir.join(digest);

    let (client, _sync_token) = if session_file.exists() {
        match restore_session(&session_file).await {
            Ok((client, token)) => (client, token), // must return the tuple too
            Err(e) => return Err(e),
        }
    } else {
        match login(
            &data_dir,
            &session_file,
            username.clone(),
            password,
            homeserver.clone(),
        )
        .await
        {
            Ok(client) => (client, None),
            Err(e) => return Err(e),
        }
    };

    let client2 = client.clone();
    //let client3 = client.clone();
    let room_alias_id = match RoomOrAliasId::parse(room.clone()) {
        Ok(response) => response,
        Err(e) => return Err(e.into()),
    };
    let room_id = to_room_id(&client2, &room_alias_id).await?;
    let mut counter = 0;
    let mroom = loop {
        match client2.join_room_by_id(&room_id).await {
            Ok(response) => {
                break response;
            }
            Err(..) => {
                counter += 1;
                let block_time = Duration::from_millis(5000);

                sleep(block_time).await;
                if counter == 600 {
                    return Err(anyhow!("Homeserver antwortet nicht"));
                };
            }
        };
    };
    if typing {
        mroom.typing_notice(true).await?;
    }
    let settings = SyncSettings::new()
        .timeout(Duration::ZERO)
        .filter(Filter::FilterDefinition(
            FilterDefinition::with_lazy_loading(),
        ));

    let resultat: Result<Vec<String>, anyhow::Error> = match event_type {
        "download" => {
            let mut infos = Vec::new();
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            let event_id: OwnedEventId = message_id.clone().unwrap().try_into()?;

            // 1. Fetch the event by its ID (hits the /rooms/{id}/event/{eventId} endpoint).
            let event = mroom.event(&event_id, None).await?;
            // Bail if still UTD (key genuinely missing)
            if let TimelineEventKind::UnableToDecrypt { .. } = event.kind {
                anyhow::bail!("event could not be decrypted (missing room key)");
            }
            // 3. Deserialize the decrypted event into RoomMessageEventContent.
            let deserialized = event.raw().deserialize()?;

            let AnySyncTimelineEvent::MessageLike(msg) = deserialized else {
                anyhow::bail!("not a message-like event");
            };

            let Some(AnyMessageLikeEventContent::RoomMessage(content)) = msg.original_content()
            else {
                anyhow::bail!("not an m.room.message (or redacted)");
            };
            // 4. Get the MediaSource — for encrypted attachments this is
            //    MediaSource::Encrypted(EncryptedFile) containing url + key + iv + hashes.
            let source = match content.msgtype {
                MessageType::File(c) => c.source,
                MessageType::Image(c) => c.source,
                MessageType::Audio(c) => c.source,
                MessageType::Video(c) => c.source,
                _ => anyhow::bail!("not a media message"),
            };
            // 5. Download + decrypt. `true` = use the media cache.
            let request = MediaRequestParameters {
                source,
                format: MediaFormat::File,
            };
            let bytes = client.media().get_media_content(&request, false).await?;
            std::fs::write(datei.as_ref().unwrap(), &bytes)?;

            infos.push(cformat!(
                "%g:Datei {} wurde erfolreich gespeichert",
                datei.unwrap()
            ));
            Ok(infos)
        }
        "invited" => {
            let mut infos = Vec::new();
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            // Invites delivered in THIS response:
            //for room_id in sync_response.rooms.invited.keys() {
            //    cprintln!("%g:New invite:%_:\n {room_id}\n");
            //}

            let invited = client2.invited_rooms();
            for room in invited {
                let name = room
                    .display_name()
                    .await
                    .map(|n| n.to_string())
                    .unwrap_or_else(|_| room.room_id().to_string());
                cprintln!(
                    "%g:Invited:%_:\n {} ({})",
                    room.display_name().await?,
                    room.room_id()
                );
                // Who invited you — needs the invite_state from sync
                if let Ok(details) = room.invite_details().await
                    && let Some(inviter) = details.inviter
                {
                    cprintln!("  invited by {}", inviter.user_id());
                }
                cprint!("%g:Join \"{name}\"? [y/n/SKIP] ");
                io::stdout().flush()?;

                let mut answer = String::new();
                io::stdin().read_line(&mut answer)?;

                match answer.trim().to_lowercase().as_str() {
                    "y" | "yes" => {
                        room.join().await?;
                        cprintln!("%g:Joined {name}");
                    }
                    "n" | "no" => {
                        room.leave().await?; // rejects + forgets the invite
                        cprintln!("%r:Declined {name}");
                    }
                    _ => cprintln!("%r:Skipped {name}"),
                }
            }
            infos.push("Ok".to_string());
            Ok(infos)
        }
        "priority" => {
            let mut infos = Vec::new();
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            let new_state = !mroom.is_low_priority();
            mroom.set_is_low_priority(new_state, Some(0.5)).await?;
            let _rooms = with_spinner("Syncing…", client.sync_once(settings)).await?;
            infos.push(format!("{:?}", mroom.is_low_priority()));
            Ok(infos)
        }
        "get_priority" => {
            let mut infos = Vec::new();
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            infos.push(format!("{:?}", mroom.is_low_priority()));
            Ok(infos)
        }
        "favorit" => {
            let mut infos = Vec::new();
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            let new_state = !mroom.is_favourite();
            mroom.set_is_favourite(new_state, Some(0.1)).await?;
            let _rooms = with_spinner("Syncing…", client.sync_once(settings)).await?;
            infos.push(format!("{:?}", mroom.is_favourite()));
            Ok(infos)
        }
        "get_favorit" => {
            let mut infos = Vec::new();
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            infos.push(format!("{:?}", mroom.is_favourite()));
            Ok(infos)
        }
        "create_chat" => {
            let mut infos = Vec::new();
            let userid = check_user(user, &client2)
                .await
                .ok_or_else(|| anyhow!("Unknown user (no m.room.member / profile found)"))?;
            let request = CreateRoomRequest::new();
            let new_room = client2.create_room(request.clone()).await?;
            let mroom = client2.join_room_by_id(new_room.room_id()).await?;
            mroom.enable_encryption().await?;
            match mroom.invite_user_by_id(&userid).await {
                Ok(_) => infos.push(cformat!("Chat Partner eingeladen:")),
                Err(e) => {
                    return Err(e.into());
                }
            }
            infos.push(format!("{}",new_room.room_id()));
            Ok(infos)
            //Ok(new_room.room_id().to_owned()
        }
        "create_dm" => {
            let mut infos = Vec::new();
            let userid: OwnedUserId = check_user(user, &client2)
                .await
                .ok_or_else(|| anyhow!("Unknown user (no m.room.member / profile found)"))?;
            let new_room = client2.create_dm(&userid).await?;
            //Ok(new_room.room_id().to_owned())
            infos.push(format!("{}",new_room.room_id()));
            Ok(infos)
        }
        "list_delays" => {
            let response = client2
                .send(get_all_delayed_events::msc4140::Request::new())
                .await?;
            let infos: Vec<String> = response
                .delayed_events
                .iter()
                .map(|d| format!("DelayId: {}\nRaum: {}\nType: {}\nVerzögerung: {:?}\nGestartet: {:?}", d.delay_id, d.room_id, d.event_type, d.delay, d.running_since))
                .collect();
            Ok(infos)
        }

        "text_delayed" => {
            let mut infos = Vec::new();
            // Deliver in <x> min
            let delay = Duration::from_mins(delay.unwrap().try_into()?);

            let html = nachricht.clone().unwrap();
            let plain = from_read(html.as_bytes(), 80).unwrap();
            let content = match text_type.unwrap().as_str() {
                "plain" => RoomMessageEventContent::text_plain(nachricht.unwrap()),
                "markdown" => RoomMessageEventContent::text_markdown(nachricht.unwrap()),
                "html" => RoomMessageEventContent::text_html(plain, nachricht.unwrap()),
                other => return Err(anyhow!("Unbekanntes Format: {other}")),
            };
            //let content = RoomMessageEventContent::text_markdown(nachricht.clone().unwrap());

            let response = mroom
                .send_raw("m.room.message", serde_json::to_value(content)?)
                .into_delayed(delay)
                .await?;

            let delay_id = response.delay_id;
            infos.push(delay_id.to_string());
            Ok(infos)
        }
        "notiz_delayed" => {
            let mut infos = Vec::new();
            // Deliver in <x> min
            let delay = Duration::from_mins(delay.unwrap().try_into()?);

            let html = nachricht.clone().unwrap();
            let plain = from_read(html.as_bytes(), 80).unwrap();
            let content = match text_type.unwrap().as_str() {
                "plain" => RoomMessageEventContent::notice_plain(nachricht.unwrap()),
                "markdown" => RoomMessageEventContent::notice_markdown(nachricht.unwrap()),
                "html" => RoomMessageEventContent::notice_html(plain, nachricht.unwrap()),
                other => return Err(anyhow!("Unbekanntes Format: {other}")),
            };

            let response = mroom
                .send_raw("m.room.message", serde_json::to_value(content)?)
                .into_delayed(delay)
                .await?;

            let delay_id = response.delay_id;
            infos.push(delay_id.to_string());
            Ok(infos)
        }
        "datei_delayed" => {
            let mut infos = Vec::new();
            // Deliver in <x> min
            let delay = Duration::from_mins(delay.unwrap().try_into()?);
            let data = fs::read(datei.clone().unwrap()).await?;

            let delay_id = send_media_delayed(
                &client2,
                &mroom,
                &datei.clone().unwrap(),
                &nachricht.clone().unwrap(),
                data,
                delay,
            )
            .await?;
            infos.push(delay_id.to_string());
            Ok(infos)
        }
        "restart_delay" => {
            // Restart the scheduled message before it's delivered
            let mut infos = Vec::new();
            let response = client2
                .update_delayed_event(
                    delay_id.unwrap(),
                    update_delayed_event::UpdateAction::Restart,
                    None,
                )
                .await;
            match response {
                Ok(..) => infos.push("Ok".to_string()),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "send_now_delay" => {
            // Send now the scheduled message before it's delivered
            let mut infos = Vec::new();
            let response = client2
                .update_delayed_event(
                    delay_id.unwrap(),
                    update_delayed_event::UpdateAction::Send,
                    None,
                )
                .await;
            match response {
                Ok(..) => infos.push("Ok".to_string()),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "cancel_delay" => {
            // Cancel the scheduled message before it's delivered
            let mut infos = Vec::new();
            let response = client2
                .update_delayed_event(
                    delay_id.unwrap(),
                    update_delayed_event::UpdateAction::Cancel,
                    None,
                )
                .await;
            match response {
                Ok(..) => infos.push("Ok".to_string()),
                Err(e) => {
                    return Err(e.into());
                }
            }

            Ok(infos)
        }
        "ban" => {
            let mut infos = Vec::new();
            let my_id = client.user_id().unwrap(); // &UserId
            let userid = check_user(user, &client2)
                .await
                .ok_or_else(|| anyhow!("Unknown user (no m.room.member / profile found)"))?;

            match mroom.get_member(my_id).await? {
                Some(me_member) if me_member.can_ban() => {
                    mroom.ban_user(&userid, Some(&grund.unwrap())).await?;
                    infos.push(cformat!("%g:User {:?} wurde gebannt", userid));
                }
                Some(_) => return Err(anyhow!("Kein Ban-Recht")),

                None => return Err(anyhow!("Eigenes Member-Objekt nicht gefunden")),
            }
            Ok(infos)
        }
        "unban" => {
            let mut infos = Vec::new();
            let my_id = client.user_id().unwrap(); // &UserId
            let userid = check_user(user, &client2)
                .await
                .ok_or_else(|| anyhow!("Unknown user (no m.room.member / profile found)"))?;

            match mroom.get_member(my_id).await? {
                Some(me_member) if me_member.can_ban() => {
                    mroom.unban_user(&userid, Some(&grund.unwrap())).await?;
                    infos.push(cformat!("%g:Der Bann von {:?} wurde aufgehoben", userid));
                }
                Some(_) => return Err(anyhow!("Kein Ban-Recht")),

                None => return Err(anyhow!("Eigenes Member-Objekt nicht gefunden")),
            }
            Ok(infos)
        }
        "kick" => {
            let mut infos = Vec::new();
            let my_id = client.user_id().unwrap(); // &UserId
            let userid = check_user(user, &client2)
                .await
                .ok_or_else(|| anyhow!("Unknown user (no m.room.member / profile found)"))?;

            match mroom.get_member(my_id).await? {
                Some(me_member) if me_member.can_ban() => {
                    mroom.kick_user(&userid, Some("Bitte Regeln lesen")).await?;
                    infos.push(cformat!("%g:User {:?} wurde per Kick entfernt", userid));
                }
                Some(_) => return Err(anyhow!("Kein Ban-Recht")),

                None => return Err(anyhow!("Eigenes Member-Objekt nicht gefunden")),
            }
            Ok(infos)
        }
        "find" => {
            let mut infos = Vec::new();
            let event_id: OwnedEventId = message_id.clone().unwrap().try_into()?;
            // Fetch the event AND its m.replace relations (edits) in one call.
            let (event, edits) = mroom
                .load_or_fetch_event_with_relations(
                    event_id.as_ref(),
                    Some(vec![RelationType::Replacement]),
                    None,
                )
                .await?;

            // Only print m.room.message events.
            let Ok(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(msg))) =
                event.raw().deserialize()
            else {
                return Err(anyhow!("Event ist keine Nachricht"));
            };
            let Some(original) = msg.as_original() else {
                return Err(anyhow!("Event ist gelöscht"));
            };
            // 3. Latest edit wins: take the msgtype from the last edit's new_content.
            let last_edit = edits.last();
            let edited_msgtype = last_edit.and_then(|edit| match edit.raw().deserialize() {
                Ok(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
                    SyncRoomMessageEvent::Original(ev),
                ))) => match ev.content.relates_to {
                    Some(Relation::Replacement(re)) => Some(re.new_content.msgtype),
                    _ => None,
                },
                _ => None,
            });
            let msgtype = edited_msgtype.as_ref().unwrap_or(&original.content.msgtype);

            // 4. Timestamp: last edit's time, or the original's if never edited.
            let ts = last_edit
                .and_then(|edit| edit.timestamp())
                .or_else(|| event.timestamp());

            let date = ts
                .and_then(|ts| Timestamp::from_millisecond(ts.get().into()).ok())
                .map(|t| {
                    ZonedDateTime::new(t, TimeZone::system())
                        .strftime("%Y-%m-%d %H:%M:%S")
                        .to_string()
                })
                .unwrap_or_else(|| "unknown".to_owned());

            // 5. Print — media messages show filename + MXC URI.
            let text = match msgtype {
                MessageType::File(f) => format!("file: {} ({})", f.body, media_uri(&f.source)),
                MessageType::Audio(a) => format!("audio: {} ({})", a.body, media_uri(&a.source)),
                MessageType::Image(i) => format!("image: {} ({})", i.body, media_uri(&i.source)),
                MessageType::Video(v) => format!("video: {} ({})", v.body, media_uri(&v.source)),
                other => other.body().to_owned(), // Text, Notice, Emote, Location…
            };

            infos.push(cformat!(
                "%g:Sender:%_: {}\n%g:Datum:%_: {}\n%g:Nachricht:%_: {}",
                original.sender,
                date,
                text
            ));
            Ok(infos)
        }
        "joined" => {
            let mut infos = Vec::new();
            for r in client2.joined_rooms() {
                let name = r
                    .cached_display_name()
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| r.room_id().to_string());
                infos.push(format!("{} - {}", r.room_id(), name));
            }
            Ok(infos)
        }
        "left" => {
            let infos: Vec<String> = client2
                .left_rooms()
                .iter()
                .map(|r| match r.canonical_alias() {
                    Some(alias) => format!("{} - {}", r.room_id(), alias),
                    None => r.room_id().to_string(),
                })
                .collect();

            Ok(infos)
        }
        "get_room_infos" => {
            let _rooms = with_spinner("Syncing…", client.sync_once(settings.clone())).await?;
            let mut infos = Vec::new();
            let room = client2.get_room(&room_id);

            infos.push(cformat!(
                "%g:RoomId:%_:\n{}",
                room.as_ref().expect("Fehler").room_id()
            ));

            match room.clone().expect("Fehler").version() {
                Some(v) => {
                    infos.push(cformat!("\n%g:Die Raumversion ist:%_:\n{}", v));
                }
                None => {
                    return Err(anyhow!("Unknown (no m.room.create event seen yet)"));
                }
            }

            // All Aliases
            let canonical: Option<OwnedRoomAliasId> =
                room.as_ref().expect("Fehler").canonical_alias();
            let alts: Vec<OwnedRoomAliasId> = room.as_ref().expect("Fehler").alt_aliases();
            infos.push(cformat!("\n%g:Canonical Aliases:%_:\n{:?}", canonical));
            infos.push(cformat!("\n%g:Aliases:%_:\n{:?}", alts));

            // Alle Raummitglieder mit ihrem effektiven Level
            match mroom.members(RoomMemberships::empty()).await {
                Ok(pls) => {
                    infos.push(cformat!(
                        "\n%g:User:%_: <User> <PowerLevel> <Rolle> <Status>"
                    ));
                    for member in pls {
                        let role =
                            RoomMemberRole::suggested_role_for_power_level(member.power_level());
                        infos.push(cformat!(
                            "{} - {:?} - {:?} - {}",
                            member.user_id(),
                            member.power_level(),
                            role,
                            member.membership()
                        ));
                    }
                }
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "remove" => {
            let mut infos = Vec::new();
            let id: OwnedEventId = message_id.clone().unwrap().try_into()?;
            let exists = event_exists(mroom.clone(), &id).await?;

            if !exists {
                return Err(anyhow!("Event '{id}' not found"));
            }

            // skip if already redacted
            if let Ok(event) = mroom.load_or_fetch_event(&id, None).await
                && let Ok(deserialized) = event.raw().deserialize()
                && deserialized.is_redacted()
            {
                infos.push(cformat!("%g:Event '{id}' ist bereits gelöscht"));
                return Ok(infos);
            }

            let reason = Some("Unnötig");
            match mroom.redact(&id, reason, None).await {
                Ok(_) => infos.push(cformat!("%g:Event {id} wurde gelöscht")),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "search" => {
            let mut from: Option<String> = None;
            let mut infos = Vec::new();
            loop {
                let mut opts = MessagesOptions::backward();
                opts.limit = uint!(50);
                opts.from = from.clone();
                opts.filter = assign!(RoomEventFilter::default(), { types:
                    Some(vec![
                        "m.room.message".to_owned(),
                        "m.room.encrypted".to_owned(), // needed in E2EE rooms
                    ]),
                });
                let page = mroom.messages(opts).await?;
                for event in &page.chunk {
                    if let Ok(AnySyncTimelineEvent::MessageLike(msg)) = event.raw().deserialize()
                        && let Some(AnyMessageLikeEventContent::RoomMessage(content)) =
                            msg.original_content()
                        && let MessageType::Text(text) = content.msgtype
                    {
                        let date = event
                            .timestamp()
                            .and_then(|ts| Timestamp::from_millisecond(ts.get().into()).ok())
                            .map(|t| {
                                ZonedDateTime::new(t, TimeZone::system())
                                    .strftime("%Y-%m-%d %H:%M:%S")
                                    .to_string()
                            })
                            .unwrap_or_else(|| "unknown".to_owned());
                        if text.body.contains(&nachricht.clone().unwrap()) {
                            infos.push(cformat!(
                                "%g:EventId:%_:\n{}\n%g:Datum:%_:\n{}\n%g:Nachricht:%_:\n{}\n",
                                msg.event_id(),
                                date,
                                text.body
                            ));
                        }
                    }
                }

                match page.end {
                    Some(token) => from = Some(token),
                    None => break, // start of room history reached
                }
            }
            Ok(infos)
        }
        "fetch" => {
            let mut from: Option<String> = None;
            let mut remaining = fetch_count.unwrap();
            let mut printed = 0usize;
            let mut infos = Vec::new();
            while remaining > 0 {
                let mut options = MessagesOptions::backward().from(from.as_deref());
                options.limit = UInt::try_from(remaining.min(100)).unwrap_or(UInt::MAX);
                options.filter = assign!(RoomEventFilter::default(), { types:
                    Some(vec![
                        "m.reaction".to_owned(),
                        "m.room.message".to_owned(),
                        "m.room.encrypted".to_owned(), // needed in E2EE rooms
                    ]),
                });

                let messages = mroom.messages(options).await?;
                for event in messages.chunk.iter().rev() {
                    let date = event
                        .timestamp()
                        .and_then(|ts| Timestamp::from_millisecond(ts.get().into()).ok())
                        .map(|t| {
                            ZonedDateTime::new(t, TimeZone::system())
                                .strftime("%Y-%m-%d %H:%M:%S")
                                .to_string()
                        })
                        .unwrap_or_else(|| "unknown".to_owned());

                    if let Ok(AnySyncTimelineEvent::MessageLike(msg)) = event.raw().deserialize() {
                        match msg.original_content() {
                            Some(AnyMessageLikeEventContent::RoomMessage(content)) => {
                                match &content.msgtype {
                                    MessageType::Text(text) => {
                                        infos.push(cformat!(
                                            "%g:ID:%_:\n{}\n%g:Gesendet:%_:\n{}\n%g:Text:%_:\n{}\n",
                                            msg.event_id(),
                                            date,
                                            text.body
                                        ));
                                        printed += 1;
                                    }
                                    MessageType::File(c) => {
                                        infos.push(cformat!(
                                            "%g:ID:%_:\n{}\n%g:Gesendet:%_:\n{}\n%g:File:%_:\n{} {}\n",
                                            msg.event_id(),
                                            date,
                                            c.filename(),
                                            c.caption().unwrap_or("")
                                        ));
                                        printed += 1;
                                    }
                                    MessageType::Image(c) => {
                                        infos.push(cformat!(
                                            "%g:ID:%_:\n{}\n%g:Gesendet:%_:\n{}\n%g:Image:%_:\n{} {}\n",
                                            msg.event_id(),
                                            date,
                                            c.filename(),
                                            c.caption().unwrap_or("")
                                        ));
                                        printed += 1;
                                    }
                                    MessageType::Audio(c) => {
                                        infos.push(cformat!(
                                            "%g:ID:%_:\n{}\n%g:Gesendet:%_:\n{}\n%g:Audio:%_:\n{} {}\n",
                                            msg.event_id(),
                                            date,
                                            c.filename(),
                                            c.caption().unwrap_or("")
                                        ));
                                        printed += 1;
                                    }
                                    MessageType::Video(c) => {
                                        infos.push(cformat!(
                                            "%g:ID:%_:\n{}\n%g:Gesendet:%_:\n{}\n%g:Video:%_:\n{} {}\n",
                                            msg.event_id(),
                                            date,
                                            c.filename(),
                                            c.caption().unwrap_or("")
                                        ));
                                        printed += 1;
                                    }
                                    _ => {}
                                }
                            }
                            Some(AnyMessageLikeEventContent::Reaction(content)) => {
                                infos.push(cformat!(
                                    "%g:ID:%_:\n{}\n%g:Gesendet:%_:\n{}\n%g:Reaction:%_:\n{} -> {}",
                                    msg.event_id(),
                                    date,
                                    content.relates_to.key,
                                    content.relates_to.event_id,
                                ));
                                printed += 1;
                            }
                            _ => {}
                        }
                    }
                }

                remaining = remaining.saturating_sub(printed as u64);
                match messages.end {
                    Some(token) => from = Some(token),
                    None => break, // hit start of room history
                }
            }
            Ok(infos)
        }
        "room_version" => {
            let mut infos = Vec::new();
            let room = client2.get_room(&room_id);
            match room.clone().expect("Fehler").version() {
                Some(v) => {
                    let version = room
                        .clone()
                        .expect("Fehler")
                        .version()
                        .map(|v| v.to_string());
                    if version == Some(room_version.expect("Fehler").to_string()) {
                        return Err(anyhow!("The Room version is already: {v}"));
                    }
                }
                None => {
                    return Err(anyhow!("Unknown (no m.room.create event seen yet)"));
                }
            }
            // Get joined users:
            let members = match room {
                Some(room) => room.members(RoomMemberships::JOIN).await?,
                None => {
                    return Err(anyhow!("Room not found"));
                }
            };

            let request = match room_version {
                Some(6) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V6),
                Some(7) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V7),
                Some(8) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V8),
                Some(9) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V9),
                Some(10) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V10),
                Some(11) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V11),
                Some(12) => UpgradeRoomRequest::new(room_id.to_owned(), RoomVersionId::V12),
                _ => {
                    return Err(anyhow!("Only room version from 6 to 12 are supported"));
                }
            };
            let response = client2.send(request).await?;
            infos.push(response.replacement_room.to_string());
            let mroom = client2.join_room_by_id(&response.replacement_room).await?;

            // Invite old users
            for member in members {
                let user_id: &UserId = member.user_id();
                let member2 = format!("{}", user_id);
                if username != member2 {
                    mroom.invite_user_by_id(user_id).await?;
                }
            }
            Ok(infos)
        }
        "join" => {
            let mut infos = Vec::new();
            let raum2: OwnedRoomId = match raum.clone() {
                Some(s) => s.clone().try_into()?,
                None => {
                    return Err(anyhow!("Keine RoomId vorhanden"));
                }
            };
            match client2.join_room_by_id(&raum2).await {
                Ok(_) => infos.push(cformat!("%g: Erfolgreich dem Raum beigetreten")),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "forget" => {
            let mut infos = Vec::new();
            let raum2: OwnedRoomId = match raum.clone() {
                Some(s) => s.clone().try_into()?,
                None => {
                    return Err(anyhow!("Keine RoomId vorhanden"));
                }
            };
            let mroom = match client2.get_room(&raum2) {
                Some(mroom) => mroom,
                None => {
                    return Err(anyhow!("Fehler beim Holen der Raum Infos"));
                }
            };

            match mroom.forget().await {
                Ok(_) => infos.push(cformat!("%g:Raum erfolgreich vergessem")),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "leave" => {
            let mut infos = Vec::new();
            let raum2: OwnedRoomId = raum.clone().unwrap().try_into()?;
            let mroom = client2.join_room_by_id(&raum2).await?;
            match mroom.leave().await {
                Ok(_) => infos.push(cformat!("%g:Raum erfolgreich verlassen")),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "power" => {
            let mut infos = Vec::new();
            if let Some(userid) = check_user(user, &client2).await {
                match mroom
                    .update_power_levels(vec![(&userid, level.unwrap().into())])
                    .await
                {
                    Ok(_) => infos.push(cformat!("%g:Power Level erfolgreich verändert")),
                    Err(e) => {
                        return Err(e.into());
                    }
                }
            }
            Ok(infos)
        }
        "verify" => {
            let mut infos = Vec::new();
            match sync_verify(client2.clone()).await {
                Ok(_) => infos.push(cformat!("Erfolgreich verifiziert")),
                Err(e) => {
                    return Err(e);
                }
            }
            Ok(infos)
        }
        "remove_alias" => {
            let mut infos = Vec::new();
            let alias2 = RoomAliasId::parse(remove_alias.unwrap())?;
            if client2
                .is_room_alias_available(&alias2.clone())
                .await
                .unwrap()
            {
                match client2.remove_room_alias(&alias2).await {
                    Ok(_) => infos.push(cformat!("Alias wurde gelöscht")),
                    Err(e) => {
                        return Err(e.into());
                    }
                }
            }
            Ok(infos)
        }
        "set_alias" => {
            let mut infos = Vec::new();
            let alias = RoomAliasId::parse(set_alias.unwrap())?;

            // 1. Publish the alias in the room directory.
            match mroom
                .privacy_settings()
                .publish_room_alias_in_room_directory(&alias)
                .await
            {
                Ok(true) => infos.push(cformat!(
                    "success: alias {alias} published in room directory"
                )),
                Ok(false) => infos.push(cformat!(
                    "%r:alias {alias} is already taken, skipping publish"
                )),
                Err(e) => {
                    return Err(e.into());
                }
            }

            // 2. Set it as the canonical alias.
            match mroom
                .privacy_settings()
                .update_canonical_alias(Some(alias.to_owned()), vec![])
                .await
            {
                Ok(_) => infos.push(cformat!("Alias als Canonical eingetragen")),
                Err(e) => {
                    return Err(e.into());
                }
            }
            Ok(infos)
        }
        "invite" => {
            let mut infos = Vec::new();
            if let Some(userid) = check_user(user, &client2).await {
                match mroom.invite_user_by_id(&userid).await {
                    Ok(_) => infos.push(cformat!("%g:User erfolgreich eingeladen")),
                    Err(e) => {
                        return Err(e.into());
                    }
                }
            }
            Ok(infos)
        }
        "redact_old_messages" => {
            let cutoff: i64 = ZonedDateTime::now()
                .checked_sub(jiff::Span::new().days(max_age_days.unwrap()))?
                .timestamp()
                .as_millisecond();

            let rclient = RClient::new();
            let mut token: Option<String> = None;
            let mut wieviel = Vec::new();
            let mut anzahl = 0;
            loop {
                let mut opts = MessagesOptions::new(Direction::Backward);
                opts.from = token;
                opts.limit = 100u32.into();
                opts.filter = assign!(RoomEventFilter::default(), { types:
                    Some(vec![
                        "m.room.message".to_owned(),
                        "m.room.encrypted".to_owned(), // needed in E2EE rooms
                     ]),
                });

                let resp = mroom.messages(opts).await?;

                for event in &resp.chunk {
                    // Only m.room.message events
                    let Ok(AnySyncTimelineEvent::MessageLike(
                        AnySyncMessageLikeEvent::RoomMessage(msg),
                    )) = event.raw().deserialize()
                    else {
                        continue;
                    };
                    // Age check
                    let ts: i64 = event.timestamp().map(|ts| ts.get().into()).unwrap_or(0);
                    if ts < cutoff {
                        continue;
                    }

                    // Skip already-redacted events; keep only text + file/media
                    let Some(original) = msg.as_original() else {
                        continue;
                    };

                    let mxc = match &original.content.msgtype {
                        MessageType::Text(_) => None,
                        MessageType::File(f) => mxc_of(&f.source),
                        MessageType::Image(i) => mxc_of(&i.source),
                        MessageType::Audio(a) => mxc_of(&a.source),
                        MessageType::Video(v) => mxc_of(&v.source),
                        _ => continue,
                    };

                    let event_id = msg.event_id().to_owned();
                    match mroom.redact(&event_id.clone(), Some("expired"), None).await {
                        Ok(_) => anzahl += 1,
                        Err(e) => {
                            ceprintln!("%r:Nachricht {event_id} konnte nicht gelöscht werden: {e}");
                            continue;
                        }
                    }
                    if let Some(mxc) = mxc
                        && let Err(e) = delete_media(&rclient, &homeserver.clone(), &mxc).await
                    {
                        ceprintln!("%r:failed to delete media {mxc}: {e}");
                    }
                }

                match resp.end {
                    Some(end) => token = Some(end),
                    None => break, // reached the start of the room
                }
            }
            wieviel.push(format!("{}", anzahl));
            Ok(wieviel)
        }
        &_ => todo!(),
    };

    mroom.typing_notice(false).await?;
    resultat
}

/// Restore a previous session.
async fn restore_session(session_file: &Path) -> anyhow::Result<(Client, Option<String>)> {
    /*
    cprintln!(
        "Previous session found in '{}'",
        session_file.to_string_lossy()
    );
    */
    // The session was serialized as JSON in a file.
    let serialized_session = fs::read_to_string(session_file).await?;
    let FullSession {
        client_session,
        user_session,
        sync_token,
    } = serde_json::from_str(&serialized_session)?;

    // Build the client with the previous settings from the session.
    let mut counter = 0;
    let client = loop {
        match Client::builder()
            .homeserver_url(client_session.homeserver.clone())
            .sqlite_store(
                client_session.db_path.clone(),
                Some(&client_session.passphrase.clone()),
            )
            .build()
            .await
        {
            Ok(response) => {
                break response;
            }
            Err(_error) => {
                //let wait = rng.random_range(start_rng..end_rng);
                let block_time = Duration::from_millis(5000);
                sleep(block_time).await;
                counter += 1;
                if counter == 600 {
                    return Err(anyhow!("Homeserver hat nicht geantwortet"));
                };
            }
        };
    };
    //println!("Restoring session for {}…", user_session.meta.user_id);

    // Restore the Matrix user session.
    client.restore_session(user_session).await?;

    Ok((client, sync_token))
}

// Login with a new device.
async fn login(
    data_dir: &Path,
    session_file: &Path,
    username: String,
    password: String,
    homeserver: String,
) -> anyhow::Result<Client> {
    let (client, client_session) = match build_client(data_dir, homeserver).await {
        Ok((client, session)) => (client, session),
        Err(e) => {
            return Err(e);
        }
    };

    let matrix_auth = client.matrix_auth();

    match matrix_auth
        .login_username(&username, &password)
        .initial_device_display_name("macli")
        .await
    {
        Ok(_) => {}
        Err(error) => {
            return Err(anyhow!("Fehler beim Einloggen: {}", error));
        }
    }

    let user_session = match matrix_auth.session() {
        Some(user_session) => user_session,
        None => return Err(anyhow!("A logged-in client should have a session")),
    };
    let serialized_session = serde_json::to_string(&FullSession {
        client_session,
        user_session,
        sync_token: None,
    })?;
    fs::write(session_file, serialized_session).await?;
    Ok(client)
}

/// Build a new client.
async fn build_client(
    data_dir: &Path,
    homeserver: String,
) -> anyhow::Result<(Client, ClientSession)> {
    let mut rng = UnwrapErr(SysRng);
    let db_subfolder = rng.next_u32().to_string();
    let db_path = data_dir.join(db_subfolder);

    let passphrase = rng.next_u32().to_string();

    // Schleife um einen sofortigen Abbruch vorzubeugen wegen Erreichbarkeit
    let mut counter = 0;
    loop {
        match Client::builder()
            .homeserver_url(&homeserver)
            .sqlite_store(&db_path, Some(&passphrase))
            .build()
            .await
        {
            Ok(client) => {
                return Ok((
                    client,
                    ClientSession {
                        homeserver,
                        db_path,
                        passphrase,
                    },
                ));
            }
            Err(_error) => {
                let block_time = Duration::from_millis(1000);
                sleep(block_time).await;
                counter += 1;
                if counter == 20 {
                    return Err(anyhow!("Homeserver antworten nicht"));
                };
            }
        }
    }
}

async fn wait_for_confirmation(sas: SasVerification, emoji: [Emoji; 7]) {
    cprintln!("\nDo the emojis match: \n{}", format_emojis(emoji));
    print!("Confirm with `yes/true/ok/ja` or cancel with `no/nein`: ");
    match std::io::stdout().flush() {
        Ok(_) => (),
        Err(_) => {
            ceprintln!("%r:We should be able to flush stdout");
            exit(1);
        }
    }

    let mut input = String::new();
    match std::io::stdin().read_line(&mut input) {
        Ok(_) => (),
        Err(_) => {
            ceprintln!("%r:error: unable to read user input");
            exit(1);
        }
    }

    match input.trim().to_lowercase().as_ref() {
        "yes" | "true" | "ok" | "ja" => sas.confirm().await.unwrap(),
        _ => sas.cancel().await.unwrap(),
    }
}

async fn sas_verification_handler(sas: SasVerification) {
    cprintln!(
        "Starting verification with {} {}",
        sas.other_device().user_id(),
        sas.other_device().device_id()
    );
    sas.accept().await.unwrap();

    let mut stream = sas.changes();

    while let Some(state) = stream.next().await {
        match state {
            SasState::KeysExchanged {
                emojis,
                decimals: _,
            } => {
                match emojis {
                    Some(emojis) => {
                        tokio::spawn(wait_for_confirmation(sas.clone(), emojis.emojis));
                    }
                    None => {
                        ceprintln!("%r:Verifikation unterstützt keine Emojis");
                        let _ = sas.cancel().await;
                        // or: sas.cancel().await / return / exit(1)
                    }
                }
            }
            SasState::Done { .. } => {
                let device = sas.other_device();

                cprintln!(
                    "Successfully verified device {} {} {:?}",
                    device.user_id(),
                    device.device_id(),
                    device.local_trust_state()
                );

                break;
            }
            SasState::Cancelled(cancel_info) => {
                ceprintln!(
                    "The verification has been cancelled, reason: {}",
                    cancel_info.reason()
                );

                break;
            }
            SasState::Created { .. }
            | SasState::Started { .. }
            | SasState::Accepted { .. }
            | SasState::Confirmed => (),
        }
    }
    exit(0);
}

async fn request_verification_handler(request: VerificationRequest) -> anyhow::Result<()> {
    cprintln!(
        "Accepting verification request from {}",
        request.other_user_id(),
    );
    match request.accept().await {
        Ok(_) => (),
        Err(_) => {
            ceprintln!("%r:Can't accept verification request");
            exit(1);
        }
    }
    let mut stream = request.changes();

    while let Some(state) = stream.next().await {
        match state {
            VerificationRequestState::Created { .. }
            | VerificationRequestState::Requested { .. }
            | VerificationRequestState::Ready { .. } => (),
            VerificationRequestState::Transitioned { verification } => {
                // We only support SAS verification.
                if let Verification::SasV1(s) = verification {
                    tokio::spawn(sas_verification_handler(s));
                    break;
                }
            }
            VerificationRequestState::Done | VerificationRequestState::Cancelled(_) => break,
        }
    }
    Ok(())
}

//braucht einen Hintergrund Sync?
async fn sync_verify(client: Client) -> anyhow::Result<()> {
    client.add_event_handler(
        |ev: ToDeviceKeyVerificationRequestEvent, client: Client| async move {
            let request = match client
                .encryption()
                .get_verification_request(&ev.sender, &ev.content.transaction_id)
                .await
            {
                Some(request) => request,
                None => {
                    ceprintln!("%r:Request object wasn't created");
                    return;
                }
            };
            tokio::spawn(async move {
                if let Err(e) = request_verification_handler(request).await {
                    ceprintln!("%r:Verifikation fehlgeschlagen: {e}");
                }
            });
        },
    );

    client.add_event_handler(
        |ev: OriginalSyncRoomMessageEvent, client: Client| async move {
            if let MessageType::VerificationRequest(_) = &ev.content.msgtype {
                let request = match client
                    .encryption()
                    .get_verification_request(&ev.sender, &ev.event_id)
                    .await
                {
                    Some(request) => request,
                    None => {
                        ceprintln!("%r:Request object wasn't created");
                        return;
                    }
                };
                tokio::spawn(async move {
                    if let Err(e) = request_verification_handler(request).await {
                        ceprintln!("%r:Verifikation fehlgeschlagen: {e}");
                    }
                });
            }
        },
    );

    //let _rooms = with_spinner("Syncing…", client.sync(SyncSettings::new())).await?;
    client.sync(SyncSettings::new()).await?;

    Ok(())
}
