# Stored participant refresh

`get_user_info` is a read-only Platform Operation, schema version 1. Its payload contains
`user: {id: "<positive Telegram user ID>"}`; the backend may attach causation metadata.
The adapter calls `getChat` for that private chat and requires a matching ID and type `private`.
The result is `{user: {id, first_name, last_name, username}, observed_at}`. IDs are strings,
`observed_at` is an aware UTC ISO timestamp, absent username/last name are null.

Only public card fields are returned. Bio, birth date, location and other getChat details
are neither forwarded nor persisted by this operation. Existing get_resource_info remains
restricted to groups/channels. Standard durable read-only retries and result delivery apply;
Telegram access failures remain failed operations, without altering stored profile fields.

Guardian uses this operation only for a currently accessible private conversation through
its owning bot. Deploy an adapter with this operation before enabling profile refresh.
