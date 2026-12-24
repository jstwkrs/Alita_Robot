-- Default the bot's interface language to Russian for new users and chats.
-- Existing rows keep their stored value; an empty value already resolves to ru
-- in the language repository, and the operator can switch individual accounts
-- with /lang.
ALTER TABLE users ALTER COLUMN language SET DEFAULT 'ru';
ALTER TABLE chats ALTER COLUMN language SET DEFAULT 'ru';

UPDATE users SET language = 'ru' WHERE language IS NULL OR language = '';
UPDATE chats SET language = 'ru' WHERE language IS NULL OR language = '';
