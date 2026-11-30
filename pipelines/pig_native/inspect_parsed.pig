-- Diagnostic only (parser regression tests): export every staged outcome as JSON.
outcomes = LOAD '$parsed_batches' USING BinStorage() AS ($outcome_schema);
STORE outcomes INTO '$output' USING JsonStorage();
