package org.mqtt4j.mozu;

import static com.puppycrawl.tools.checkstyle.api.TokenTypes.METHOD_DEF;

public final class MethodParametersCheck extends DeclarationCheck {

    public MethodParametersCheck() {
        super(METHOD_DEF, "Method parameters");
    }
}
