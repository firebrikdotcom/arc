//! Element keys tests and scripts can click or find. The mobile sample
//! (`crates/arc-mobile-rune/app`) includes this file too.

pub const SIGNIN_EMAIL: &str = "signin-email";
pub const SIGNIN_PASSWORD: &str = "signin-password";
pub const SIGNIN_SUBMIT: &str = "signin-submit";
pub const SIGNIN_ERROR: &str = "signin-error";
pub const SIGNIN_LEDE: &str = "signin-lede";
pub const NAV_DASHBOARD: &str = "nav-dashboard";
pub const NAV_PROFILE: &str = "nav-profile";
pub const NAV_SETTINGS: &str = "nav-settings";
// Keys the layout sets inside the library; only the flow tests look them up.
#[cfg(test)]
pub const RAIL: &str = "rail";
#[cfg(test)]
pub const RAIL_TOGGLE: &str = "rail-toggle";
pub const SIGN_OUT: &str = "sign-out";
pub const USER_NAME: &str = "topbar-user";
pub const CRUMB_HOME: &str = "crumb-home";
pub const PROFILE_NAME: &str = "profile-name";
pub const PROFILE_EMAIL: &str = "profile-email";
pub const PROFILE_SAVE: &str = "profile-save";
pub const PROFILE_NOTICE: &str = "profile-notice";
pub const PASSWORD_OLD: &str = "password-old";
pub const PASSWORD_NEW: &str = "password-new";
pub const PASSWORD_CHANGE: &str = "password-change";
pub const PASSWORD_NOTICE: &str = "password-notice";
