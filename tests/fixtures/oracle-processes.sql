-- The server allows 200 processes and uses 90 itself, and its listener counts a closed connection for
-- a while longer. With many tests at once it then refuses new ones (ORA-12516). The limit is read when
-- the server starts.
ALTER SYSTEM SET processes = 600 SCOPE = SPFILE;
SHUTDOWN IMMEDIATE
STARTUP
