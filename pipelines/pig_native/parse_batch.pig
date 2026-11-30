-- Parse ONE unchanged raw batch inside Pig and stage every outcome, valid or malformed.
-- The malformed count is computed here by Pig; the Python adapter only reads it back.
REGISTER '$udf_jar';
DEFINE NasaParse nasa.pig.ParseLog();

raw_lines = LOAD '$raw_batch' USING nasa.pig.LfLineLoader() AS (line:chararray);
outcomes = FOREACH raw_lines GENERATE FLATTEN(NasaParse(line)) AS ($outcome_schema);
STORE outcomes INTO '$parsed_output' USING BinStorage();

flags = FOREACH outcomes GENERATE (valid ? 0L : 1L) AS malformed;
batch_totals = FOREACH (GROUP flags ALL) GENERATE
    COUNT_STAR(flags) AS input_records,
    SUM(flags.malformed) AS malformed_records;
STORE batch_totals INTO '$totals_output' USING JsonStorage();

rejected = FILTER outcomes BY NOT valid;
rejection_reasons = FOREACH (GROUP rejected BY reason) GENERATE
    group AS reason,
    COUNT_STAR(rejected) AS records;
STORE rejection_reasons INTO '$reasons_output' USING JsonStorage();
