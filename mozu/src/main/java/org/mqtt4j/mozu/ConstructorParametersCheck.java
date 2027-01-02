package org.mqtt4j.mozu;

import static com.puppycrawl.tools.checkstyle.api.TokenTypes.CTOR_DEF;

public final class ConstructorParametersCheck extends DeclarationCheck {

    public ConstructorParametersCheck() {
        super(CTOR_DEF, "Constructor parameters");
    }
}
