/*
 *   Copyright (c) 2013-2022. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.worker.validation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation to provide metadata for validator rule classes.
 * Used for automatic JSON schema and form generation.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface ValidatorRuleMeta {

    String category() default "other";
    String xoaiExample() default "";
    boolean xpathAssertion() default false;
    String fixedQuantifier() default "";
    /** Registered Admin template used to lay out the JSON Schema fields. */
    String editorTemplate() default "";
    /** Registered Admin source of contextual suggestions. */
    String editorSuggestions() default "";
    Documentation[] documentation() default {};

    @Retention(RetentionPolicy.RUNTIME)
    @Target({})
    @interface Documentation {
        String language();
        String name() default "";
        String help() default "";
        /** Configuration and evaluation guidance displayed when the catalog entry is expanded. */
        String usage() default "";
        String example() default "";
    }

    /**
     * @deprecated Visible texts are resolved from the installation message bundles
     *             using the rule class name. This marker remains for discovery.
     */
    @Deprecated
    String name() default "";

    /**
     * @deprecated Visible texts are resolved from the installation message bundles.
     */
    @Deprecated
    String help() default "";
}
