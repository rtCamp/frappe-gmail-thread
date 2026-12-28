import json
from pathlib import Path

import frappe
from frappe.custom.doctype.custom_field.custom_field import create_custom_fields

MODULE = "Frappe Gmail Thread"

# Indexes for the queries the app runs most, added on every migrate (migrate_indexes). A list is a
# composite index, its columns in the order its queries filter on them.
INDEX_TO_ADD = {
    # Gmail sync finds a mail, and the thread it belongs to, by its RFC Message-ID. The column is
    # TEXT, so it is indexed by its first 255 characters: enough to tell Message-IDs apart.
    "Single Email CT": ["email_message_id(255)"],
}


def install() -> None:
    """Apply all Gmail Thread customisations (idempotent; runs on migrate)."""
    install_custom_fields()
    migrate_indexes()


def install_custom_fields() -> None:
    """Install / refresh custom fields from custom_fields.json."""
    data_file = Path(__file__).parent / "custom_fields.json"
    custom_fields: dict[str, list[dict]] = json.loads(data_file.read_text())
    # Owner tag so /desk/custom-field shows which app created these fields.
    for fields in custom_fields.values():
        for df in fields:
            df.setdefault("module", MODULE)
    create_custom_fields(custom_fields, update=True)


def migrate_indexes() -> None:
    """Add the indexes in INDEX_TO_ADD that a table doesn't have yet. Adding one that is there does
    nothing, so this runs on every migrate."""
    for doctype, fields in INDEX_TO_ADD.items():
        # add_index reads the table's indexes, and would fail on a table that isn't there.
        if not frappe.db.table_exists(doctype):
            continue
        for field in fields:
            frappe.db.add_index(doctype, [field] if isinstance(field, str) else field)
