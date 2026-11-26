// One button: it generates the first token and replaces an existing one.
function set_generate_token_label(frm) {
  frm.set_df_property(
    "custom_gmail_pubsub_generate_token",
    "label",
    frm.doc.custom_gmail_pubsub_token
      ? __("Regenerate Token")
      : __("Generate Token"),
  );
}

frappe.ui.form.on("Google Settings", {
  refresh: set_generate_token_label,
  custom_gmail_pubsub_token: set_generate_token_label,

  custom_gmail_pubsub_generate_token(frm) {
    // A random shared secret, generated in the browser so it is never a round-trip.
    const bytes = crypto.getRandomValues(new Uint8Array(24));
    const token = Array.from(bytes, (b) =>
      b.toString(16).padStart(2, "0"),
    ).join("");
    frm.set_value("custom_gmail_pubsub_token", token);

    const url = `${window.location.origin}/api/method/frappe_gmail_thread.api.pubsub.callback?token=${token}`;
    frappe.msgprint({
      title: __("Pub/Sub Push Endpoint"),
      indicator: "green",
      message:
        __(
          "Set your Pub/Sub subscription's push endpoint to the URL below first, then save this form. Copy it now: the token is hidden after saving.",
        ) +
        `<br><br><code style="user-select:all;word-break:break-all">${frappe.utils.escape_html(
          url,
        )}</code>`,
    });
  },

  custom_gmail_pubsub_clear_token(frm) {
    // The token field is read-only, so this is the only way to turn verification off.
    frm.set_value("custom_gmail_pubsub_token", "");
    frappe.show_alert(__("Save this form to stop verifying Pub/Sub pushes."));
  },
});
