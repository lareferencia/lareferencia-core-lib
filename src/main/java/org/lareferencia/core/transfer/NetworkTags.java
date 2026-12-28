package org.lareferencia.core.transfer;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;

/** Keep tag identity and size limits identical for JSON and spreadsheet imports. */
public final class NetworkTags {
    private NetworkTags() {}

    public static List<String> normalize(List<String> values) {
        if (values == null) return List.of();
        if (values.size() > 50) throw new IllegalArgumentException("At most 50 tags are allowed");
        LinkedHashSet<String> result = new LinkedHashSet<>();
        for (String value : values) {
            if (value == null) throw new IllegalArgumentException("Tags must be strings");
            String tag = java.text.Normalizer.normalize(value.trim(), java.text.Normalizer.Form.NFC).toLowerCase(Locale.ROOT);
            if (tag.isEmpty() || tag.length() > 100 || tag.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException("Tags must contain 1 to 100 characters without control characters");
            result.add(tag);
        }
        return List.copyOf(result);
    }
}
