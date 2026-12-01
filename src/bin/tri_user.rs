use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use tri::client;
use tri::model::{UserRole, parse_mail_events};
use tri::output;
use tri::protocol::{Request, Response};

#[derive(Debug, Parser)]
#[command(
    name = "tri_user",
    about = "manage tri users and email notification settings"
)]
struct Args {
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show the current user's profile and notification settings.
    Me,
    /// Set or clear a user's email address (defaults to your own account).
    SetEmail {
        /// Target username (administrator only).
        #[arg(long)]
        user: Option<String>,
        /// Email address to bind.
        #[arg(required_unless_present = "clear", conflicts_with = "clear")]
        email: Option<String>,
        /// Remove the configured email address.
        #[arg(long)]
        clear: bool,
    },
    /// Set your default task email notification events (e.g. end,fail | all | none).
    SetMailType {
        /// Comma-separated events: begin,end,fail,cancel, all, or none.
        events: String,
    },
    /// List all registered users (administrator only).
    List,
    /// Register a new user (administrator only).
    Add {
        username: String,
        #[arg(long, default_value = "user")]
        role: UserRole,
        #[arg(long)]
        email: Option<String>,
        #[arg(long = "mail-type", default_value = "none")]
        mail_type: String,
    },
    /// Change a user's role between 'user' and 'admin' (administrator only).
    SetRole { username: String, role: UserRole },
    /// Enable a user account (administrator only).
    Enable { username: String },
    /// Disable a user account (administrator only).
    Disable { username: String },
    /// Send a test email through the configured SMTP server (administrator only).
    TestMail {
        /// Override recipient email address (defaults to your configured email).
        #[arg(long)]
        to: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let request = match args.command.unwrap_or(Command::Me) {
        Command::Me => Request::UserWhoami,
        Command::SetEmail { user, email, clear } => {
            if let Some(username) = user {
                Request::UserSetEmail {
                    username,
                    email: if clear { None } else { email },
                }
            } else {
                Request::UserUpdateSelf {
                    email: if clear { None } else { email },
                    clear_email: clear,
                    default_mail_events: None,
                }
            }
        }
        Command::SetMailType { events } => {
            let parsed = match parse_mail_events(&events) {
                Ok(parsed) => parsed,
                Err(error) if args.json => output::json_error(&error),
                Err(error) => return Err(error),
            };
            Request::UserUpdateSelf {
                email: None,
                clear_email: false,
                default_mail_events: Some(parsed),
            }
        }
        Command::List => Request::UserList,
        Command::Add {
            username,
            role,
            email,
            mail_type,
        } => {
            let parsed = match parse_mail_events(&mail_type) {
                Ok(parsed) => parsed,
                Err(error) if args.json => output::json_error(&error),
                Err(error) => return Err(error),
            };
            Request::UserAdd {
                username,
                role,
                email,
                default_mail_events: parsed,
            }
        }
        Command::SetRole { username, role } => Request::UserSetRole { username, role },
        Command::Enable { username } => Request::UserSetEnabled {
            username,
            enabled: true,
        },
        Command::Disable { username } => Request::UserSetEnabled {
            username,
            enabled: false,
        },
        Command::TestMail { to } => Request::UserTestMail { recipient: to },
    };

    let response = match client::local(&request).await {
        Ok(response) => response,
        Err(error) if args.json => output::json_error(&error),
        Err(error) => return Err(error),
    };

    match response {
        Response::User(user) if args.json => output::user_json(&user)?,
        Response::User(user) => output::user(&user),
        Response::Users(users) if args.json => output::users_json(&users)?,
        Response::Users(users) => output::users(&users),
        Response::Message(message) if args.json => {
            println!("{}", serde_json::json!({ "message": message }));
        }
        Response::Message(message) => println!("{message}"),
        other => bail!("unexpected response: {other:?}"),
    }
    Ok(())
}
