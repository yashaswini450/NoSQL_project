package nasa;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Pure parsing function executed by the Hive UDF, matching nasa-log-v2. */
public final class NasaParser {
    private static final Pattern LINE = Pattern.compile(
        "^(\\S+)[ \\t]+\\S+[ \\t]+\\S+[ \\t]+\\[([^\\]]+)\\][ \\t]+\"(.*)\"[ \\t]+([0-9]{3})(?:[ \\t]+([^ \\t]+))?[ \\t]*$");
    private static final Pattern TIME = Pattern.compile(
        "^([0-9]{2})/([A-Za-z]{3})/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})$");
    private static final Pattern REQUEST = Pattern.compile(
        "^([A-Za-z]+)[ \\t]+(.+?)(?:[ \\t]+(HTTP/[0-9]+\\.[0-9]+))?$", Pattern.CASE_INSENSITIVE);
    private static final String[] MONTHS = {"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"};
    private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss", Locale.ROOT);

    private static Object[] bad(String reason) {
        Object[] result = new Object[11];
        result[0] = false;
        result[1] = reason;
        return result;
    }

    public static Object[] parse(String input) {
        if (input == null) return bad("invalid_envelope");
        String raw = input;
        if (raw.endsWith("\n")) raw = raw.substring(0, raw.length()-1);
        if (raw.endsWith("\r")) raw = raw.substring(0, raw.length()-1);
        for (char c : raw.toCharArray()) {
            if (c > 127 || (c < 32 && c != '\t')) return bad("invalid_envelope");
        }
        Matcher line = LINE.matcher(raw);
        if (!line.matches()) return bad("invalid_envelope");
        Matcher time = TIME.matcher(line.group(2));
        if (!time.matches()) return bad("invalid_timestamp");
        LocalDateTime timestamp;
        try {
            int year = Integer.parseInt(time.group(3));
            int month = Arrays.asList(MONTHS).indexOf(time.group(2).toLowerCase(Locale.ROOT))+1;
            if (year < 1 || Integer.parseInt(time.group(8)) > 23 || Integer.parseInt(time.group(9)) > 59)
                return bad("invalid_timestamp");
            timestamp = LocalDateTime.of(year, month, Integer.parseInt(time.group(1)),
                Integer.parseInt(time.group(4)), Integer.parseInt(time.group(5)), Integer.parseInt(time.group(6)));
        } catch (RuntimeException error) {
            return bad("invalid_timestamp");
        }
        String requestText = line.group(3).replaceAll("^[ \\t]+|[ \\t]+$", "");
        Matcher request = REQUEST.matcher(requestText);
        if (!request.matches()) return bad("invalid_request");
        long bytes = 0;
        String token = line.group(5);
        if (token != null && !token.equals("-")) {
            if (!token.matches("[0-9]+")) return bad("invalid_bytes");
            String significant = token.replaceFirst("^0+", "");
            if (significant.isEmpty()) significant = "0";
            try {
                if (significant.length() > 19) return bad("invalid_bytes");
                bytes = Long.parseLong(significant);
            } catch (NumberFormatException error) {
                return bad("invalid_bytes");
            }
        }
        String formatted = FORMAT.format(timestamp);
        return new Object[] {true, null, line.group(1), formatted, formatted.substring(0,10),
            timestamp.getHour(), request.group(1).toUpperCase(Locale.ROOT), request.group(2),
            request.group(3), Integer.parseInt(line.group(4)), bytes};
    }
}
