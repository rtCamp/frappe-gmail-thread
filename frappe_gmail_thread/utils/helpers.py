import base64
import json
import re
from uuid import uuid4

import frappe
from bs4 import BeautifulSoup
from frappe.email.receive import Email, MaxFileSizeReachedError
from frappe.model.document import Document
from frappe.utils import extract_email_id, sanitize_html


class GmailInboundMail(Email):
    def __init__(self, content, email_account=None):
        # temp compatibility with frappe.email.receive.Email
        self.email_account = email_account or frappe._dict()
        if not hasattr(self.email_account, "attachment_limit"):
            self.email_account.attachment_limit = None

        super().__init__(content)
        self.text_content = self.pop_down_quoted_replies(self.text_content, "text")
        self.html_content = self.pop_down_quoted_replies(self.html_content, "html")
        self.set_content_and_type()
        self.set_to_and_cc()

    def replace_inline_images(self, attachments):
        # replace inline images
        content = self.content
        for file in json.loads(attachments):
            file = frappe.get_doc("File", file["file_doc_name"])
            if self.cid_map.get(file.name):
                content = content.replace(
                    f"cid:{self.cid_map[file.name]}", file.unique_url
                )
        return content

    # Canonical Gmail quote style applied to all normalised quote containers
    _GMAIL_QUOTE_STYLE = "margin:0px 0px 0px 0.8ex;border-left:1px solid rgb(204,204,204);padding-left:1ex"

    # A mail client puts a header line above the email it quotes, for example
    # "On Mon, 14 Dec 2026 at 17:40, Jane <jane@example.com> wrote:".
    # A long header is wrapped, so it can take up to this many lines.
    _QUOTE_HEADER_MAX_LINES = 3

    @classmethod
    def _quote_header_start(cls, text):
        """Return the position in `text` where the quoted email's header starts, or None."""
        lines = text.splitlines(keepends=True)
        starts = []
        position = 0
        for line in lines:
            starts.append(position)
            position += len(line)

        for end, line in enumerate(lines):
            # The header ends its line with "wrote:". A sentence of the sender's own
            # that has "wrote:" in the middle of a line is not a header.
            if not line.rstrip().endswith("wrote:"):
                continue
            # Go up from that line to the nearest line starting with the word "On".
            # A blank line means there is no header here: a header is never split by one.
            first = max(end - cls._QUOTE_HEADER_MAX_LINES, -1)
            for start in range(end, first, -1):
                if not lines[start].strip():
                    break
                if re.match(r"On\s", lines[start]):
                    return starts[start]
        return None

    def pop_down_quoted_replies(self, content, type):
        if type == "text":
            # Only the quoted email is dropped. A paragraph of the reply itself that
            # starts with "On" ("On Monday we ...", "Once ...") must stay.
            start = self._quote_header_start(content)
            if start is None:
                return content
            return content[:start].rstrip()
        if type == "html":
            if not content:
                return content

            soup = BeautifulSoup(content, "html.parser")

            # Normalise every client's quote element to
            # <div class="gmail_quote" style="..."> so the frontend renders
            # them all identically with a left-border just like Gmail.
            #
            # Clients and their quote structures:
            #   Gmail                    → blockquote.gmail_quote  (already correct, rewrap as div)
            #   Gmail container          → div.gmail_quote_container (keep as-is, children handled)
            #   Apple Mail/Thunderbird   → blockquote[type="cite"]
            #   Outlook                  → div#divRplyFwdMsg, div.OutlookMessageHeader
            #   Yahoo Mail               → div.yahoo_quoted
            #   Frappe outgoing          → plain <blockquote style="...">

            QUOTE_SELECTORS = [
                "blockquote[type='cite']",
                "div#divRplyFwdMsg",
                "div.OutlookMessageHeader",
                "div.yahoo_quoted",
            ]

            for selector in QUOTE_SELECTORS:
                for node in soup.select(selector):
                    new_div = soup.new_tag(
                        "div",
                        **{"class": "gmail_quote", "style": self._GMAIL_QUOTE_STYLE},
                    )
                    children = list(node.children)
                    for child in children:
                        new_div.append(child)
                    node.replace_with(new_div)

            return str(soup)

    def set_to_and_cc(self):
        """
        Set the to, cc and bcc fields from the email content.
        """
        _to_email = self.mail.get("To")
        _cc_email = self.mail.get("Cc")
        _bcc_email = self.mail.get("Bcc")
        self.to = self.get_email_list(_to_email)
        self.cc = self.get_email_list(_cc_email)
        self.bcc = self.get_email_list(_bcc_email)

    def get_email_list(self, email):
        if email:
            return [extract_email_id(e) for e in email.split(",")]
        return []


def html_to_text(html):
    soup = BeautifulSoup(html, "html.parser")
    return soup.get_text(separator=" ", strip=True)


def find_gmail_thread(
    thread_id: str | None, message_ids: list[str] | None = None
) -> str | None:
    """Return the name of the Gmail Thread a Gmail thread or its emails belong to.

    Only the name is read: callers load the thread with lock_gmail_thread(), so
    loading it here as well would read the thread and all its emails twice.

    Args:
        thread_id: The mailbox's Gmail thread id.
        message_ids: RFC Message-IDs of the email and the emails it references,
            in order of preference.

    Returns:
        The Gmail Thread name, or None when nothing matches.
    """
    thread_name = frappe.db.get_value(
        "Gmail Thread", {"gmail_thread_id": thread_id}, "name"
    )
    if thread_name:
        return thread_name

    message_ids = [x for x in (message_ids or []) if x]
    candidate_ids = [x for x in [thread_id, *message_ids] if x]
    if not candidate_ids:
        return None

    ref_parents = frappe.get_all(
        "Gmail Thread Reference",
        filters={
            "reference_id": ["in", candidate_ids],
            "parenttype": "Gmail Thread",
            "parentfield": "references",
        },
        pluck="parent",
        limit=1,
    )
    if ref_parents:
        return ref_parents[0]

    # threads imported before references were recorded: find an email already in one
    if not message_ids:
        return None
    emails = frappe.get_all(
        "Single Email CT",
        filters={
            "email_message_id": ["in", message_ids],
            "parenttype": "Gmail Thread",
            "parentfield": "emails",
        },
        fields=["email_message_id", "parent"],
        order_by="creation desc",
    )
    # first match in message_ids order (ignoring case, as the query does); its newest row
    parent_by_message_id = {}
    for row in emails:
        parent_by_message_id.setdefault(row.email_message_id.casefold(), row.parent)
    for message_id in message_ids:
        if parent := parent_by_message_id.get(message_id.casefold()):
            return parent
    return None


def collect_reference_ids(email_object, thread_id=None):
    """Return list of (reference_id, reference_type) for a parsed email.

    Includes the Gmail thread id, this message's own Message-ID, and every
    Message-ID found in the References and In-Reply-To headers.
    """
    refs = []
    seen = set()

    def _add(value, ref_type):
        if not value:
            return
        value = value.strip(" <>")
        if value and value not in seen:
            seen.add(value)
            refs.append((value, ref_type))

    if thread_id:
        _add(thread_id, "Thread-ID")
    _add(email_object.message_id, "Message-ID")

    header_values = []
    references = email_object.mail.get("References")
    if references:
        header_values.extend(references.split())
    in_reply_to = email_object.mail.get("In-Reply-To")
    if in_reply_to:
        header_values.extend(in_reply_to.split())

    for raw in header_values:
        _add(raw, "Message-ID")

    return refs


def add_thread_references(
    gmail_thread, email_object, thread_id=None, gmail_message_id=None
):
    """Append any new reference ids for this email to the thread, skipping dupes."""
    existing = {row.reference_id for row in (gmail_thread.references or [])}
    for reference_id, reference_type in collect_reference_ids(email_object, thread_id):
        if reference_id in existing:
            continue
        existing.add(reference_id)
        gmail_thread.append(
            "references",
            {
                "reference_id": reference_id,
                "reference_type": reference_type,
                "gmail_message_id": gmail_message_id,
            },
        )


def add_thread_id_reference(gmail_thread, thread_id) -> bool:
    """Record a mailbox's Gmail thread id on a thread it didn't create; True if it was added.

    Gmail thread ids are per mailbox. With the reference, find_gmail_thread() resolves that
    mailbox's later emails to this thread, including ones without References headers.
    """
    if not thread_id or thread_id == gmail_thread.gmail_thread_id:
        return False
    if any(row.reference_id == thread_id for row in gmail_thread.references or []):
        return False
    gmail_thread.append(
        "references", {"reference_id": thread_id, "reference_type": "Thread-ID"}
    )
    return True


def lock_gmail_thread(name: str) -> Document:
    """Load the thread with its row locked until the next commit.

    Syncs of different mailboxes update the same thread. A copy read before
    another sync's commit fails the timestamp check on save, so every update
    starts from a locked, current copy and commits right after saving.
    """
    if not frappe.db.transaction_writes:
        # Start from a new transaction. With snapshot isolation (MariaDB >= 11.6.2),
        # locking a row another sync changed after this transaction's first read
        # fails instead of waiting for it. With writes pending, this sync already
        # holds the thread it is working on.
        frappe.db.commit()  # nosemgrep
    return frappe.get_doc("Gmail Thread", name, for_update=True)


class AlreadyExistsError(Exception):
    pass


def create_new_email(email, gmail_account):
    # decode raw email with errors='replace' to avoid UnicodeDecodeError
    email_content = base64.urlsafe_b64decode(email["raw"].encode("ASCII")).decode(
        "utf-8", errors="replace"
    )
    email_object = GmailInboundMail(content=email_content, email_account=gmail_account)
    is_sent = False
    # check if there is a user (not website user) with the same email as the sender in frappe, if yes, then it is a sent email
    is_sent = (
        frappe.db.exists(
            "User",
            {"email": email_object.from_email, "user_type": ["!=", "Website User"]},
        )
        and True
        or False
    )

    try:
        existing_thread_name = frappe.db.get_value(
            "Single Email CT", {"email_message_id": email_object.message_id}, "parent"
        )
        if existing_thread_name:
            # locked, as concurrent syncs of other mailboxes update this thread
            gmail_thread = lock_gmail_thread(existing_thread_name)
            involved_users_linked = [
                user.account for user in gmail_thread.involved_users
            ]

            changed = add_thread_id_reference(gmail_thread, email.get("threadId"))
            if gmail_account.linked_user not in involved_users_linked:
                involved_user = frappe.get_doc(
                    doctype="Involved User", account=gmail_account.linked_user
                )
                gmail_thread.append("involved_users", involved_user)
                changed = True
            if changed:
                # keep `modified` at the latest email's date: no new email was added
                prev_modified = gmail_thread.modified
                gmail_thread.save(ignore_permissions=True)
                frappe.db.set_value(
                    "Gmail Thread",
                    gmail_thread.name,
                    "modified",
                    prev_modified,
                    update_modified=False,
                )

            raise AlreadyExistsError
    except frappe.DoesNotExistError:
        pass

    def safe_str(val):
        if val is None:
            return ""
        if isinstance(val, bytes):
            return val.decode("utf-8", errors="replace")
        if isinstance(val, str):
            return val.encode("utf-8", errors="replace").decode("utf-8")
        return str(val)

    new_email = frappe.new_doc("Single Email CT")
    new_email.gmail_message_id = safe_str(email["id"])
    new_email.subject = safe_str(email_object.subject)
    new_email.sender = safe_str(email_object.from_email)
    new_email.recipients = safe_str(", ".join(email_object.to).strip())
    new_email.cc = safe_str(", ".join(email_object.cc).strip())
    new_email.bcc = safe_str(", ".join(email_object.bcc).strip())
    new_email.content = safe_str(email_object.content)
    new_email.plain_content = safe_str(
        email_object.text_content.strip() or html_to_text(email_object.html_content)
    )
    new_email.date_and_time = email_object.date
    new_email.sender_full_name = safe_str(email_object.from_real_name)
    new_email.read_receipt = False
    new_email.read_by_recipient = False
    new_email.read_by_recipient_on = None
    new_email.gmail_account = gmail_account.name
    new_email.email_status = "Open"
    new_email.email_message_id = safe_str(email_object.message_id)
    new_email.linked_communication = None
    new_email.sent_or_received = "Sent" if is_sent else "Received"
    # save attachments to private files
    # new_email.attachments_data_html = """ # TODO: Make it work
    # <table>
    #     <thead>
    #         <tr>
    #             <th>File Name</th>
    #             <th>URL</th>
    #         </tr>
    #     </thead>
    #     <tbody>
    #         {0}
    #     </tbody>
    # """.format(
    #     "".join(["<tr><td>{0}</td><td><a href='{1}'>Open</a></td></tr>".format(attachment["file_name"], attachment["file_url"]) for attachment in attachments])
    # )
    # set email creation date to the date of the email
    new_email.creation = new_email.date_and_time
    return new_email, email_object


def replace_inline_images(new_email, email_object):
    if new_email.attachments_data:
        new_email.content = sanitize_html(
            email_object.replace_inline_images(new_email.attachments_data)
        )


def process_attachments(new_email, gmail_thread, email_object):
    attachments = []
    for attachment in email_object.attachments:
        try:
            attachment["mapped_name"] = attachment["fname"]
            if len(attachment["fname"]) >= 140:
                attachment["mapped_name"] = (
                    str(uuid4()) + "." + attachment["fname"].split(".")[-1]
                )
            _file = frappe.get_doc(
                {
                    "doctype": "File",
                    "file_name": attachment["mapped_name"],
                    "attached_to_doctype": "Gmail Thread",
                    "attached_to_name": gmail_thread.name
                    or gmail_thread.gmail_thread_id,
                    "is_private": 1,
                    "content": attachment["fcontent"],
                }
            )
            # imported by the mailbox's own sync: the thread may not be saved
            # yet, or not list this user yet, which the attach check rejects
            _file.save(ignore_permissions=True)
            attachments.append(
                {
                    "file_name": _file.file_name,
                    "file_doc_name": _file.name,
                    "is_private": _file.is_private,
                }
            )

            if attachment["fname"] in email_object.cid_map:
                email_object.cid_map[_file.name] = email_object.cid_map[
                    attachment["fname"]
                ]

        except MaxFileSizeReachedError:
            # WARNING: bypass max file size exception
            pass
        except frappe.FileAlreadyAttachedException:
            pass
        except frappe.DuplicateEntryError:
            # same file attached twice??
            pass
        except Exception:
            frappe.log_error(
                title="Gmail Thread: failed to save attachment",
                message=f"{attachment.get('fname')}\n\n{frappe.get_traceback()}",
            )
    new_email.attachments_data = json.dumps(attachments)
