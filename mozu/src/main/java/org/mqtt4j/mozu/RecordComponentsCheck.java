package org.mqtt4j.mozu;

import static com.puppycrawl.tools.checkstyle.api.TokenTypes.RECORD_DEF;

public final class RecordComponentsCheck extends DeclarationCheck {

    public RecordComponentsCheck() {
        super(RECORD_DEF, "Record components");
    }
}
