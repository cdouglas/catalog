/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.io.runtime;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/**
 * A link check of a jar against a class path, from the class files alone (nothing is loaded): every
 * class, field and method the jar's code refers to, and every lambda's interface method and target,
 * must resolve in the jar, the class path or the JDK. What does not would fail at run time with
 * {@code NoClassDefFoundError}, {@code NoSuchMethodError}, {@code NoSuchFieldError} or a lambda
 * that fails to link, on whichever path first reaches it.
 *
 * <p>Resolution searches a class, its superclasses and all its superinterfaces, as the JVM's does
 * (JVMS 5.4.3), without its access checks. Signature-polymorphic methods ({@code MethodHandle},
 * {@code VarHandle}) and members of array types resolve by definition.
 */
final class LinkCheck implements AutoCloseable {

  /** What a class declares, as its class file says. */
  private record ClassInfo(
      String superName, List<String> interfaces, Set<String> methods, Set<String> fields) {}

  private final List<ZipFile> classpath = new ArrayList<>();
  private final FileSystem jrt = FileSystems.getFileSystem(URI.create("jrt:/"));
  private final Map<String, Optional<ClassInfo>> classes = new HashMap<>();

  /** A check against {@code classpath}, searched in order after the jar checked and before the JDK. */
  LinkCheck(List<Path> classpath) {
    for (Path jar : classpath) {
      this.classpath.add(open(jar));
    }
  }

  @Override
  public void close() throws IOException {
    for (ZipFile jar : classpath) {
      jar.close();
    }
  }

  /**
   * What the classes of {@code jar} refer to that resolves nowhere, each with the classes that
   * refer to it: a class as {@code class a/b/C}, a field as {@code field a/b/C.name desc}, a method
   * as {@code method a/b/C.name(desc)}.
   */
  SortedMap<String, Set<String>> unresolved(Path jar) {
    SortedMap<String, Set<String>> problems = new TreeMap<>();
    try (ZipFile checked = open(jar)) {
      classpath.add(0, checked);
      try {
        for (String name : classNames(checked)) {
          Refs refs = new Refs(name);
          new ClassReader(bytes(checked, name)).accept(refs, ClassReader.SKIP_FRAMES);
          refs.problems.forEach(p -> problems.computeIfAbsent(p, k -> new TreeSet<>()).add(name));
        }
      } finally {
        classpath.remove(0);
        classes.clear();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return problems;
  }

  /** The internal names of every class {@code jar}'s classes refer to. */
  static Set<String> referencedClasses(Path jar) {
    Set<String> names = new TreeSet<>();
    try (ZipFile zip = open(jar)) {
      for (String name : classNames(zip)) {
        // the constant pool names every class the class refers to, and the descriptors of
        // every member and method type it refers to
        ClassReader reader = new ClassReader(bytes(zip, name));
        char[] buffer = new char[reader.getMaxStringLength()];
        for (int i = 1; i < reader.getItemCount(); i++) {
          int offset = reader.getItem(i);
          int tag = offset > 0 ? reader.readByte(offset - 1) : 0;
          if (tag == 7) { // CONSTANT_Class
            typeClass(Type.getObjectType(reader.readUTF8(offset, buffer))).ifPresent(names::add);
          } else if (tag == 12 || tag == 16) { // NameAndType, MethodType: their descriptors
            String descriptor = reader.readUTF8(offset + (tag == 12 ? 2 : 0), buffer);
            if (descriptor != null && (descriptor.startsWith("(") || descriptor.startsWith("L")
                || descriptor.startsWith("["))) {
              descriptorClasses(descriptor).forEach(names::add);
            }
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return names;
  }

  /** The names of {@code jar}'s classes, internal form. */
  static List<String> classNames(ZipFile jar) {
    List<String> names = new ArrayList<>();
    jar.stream()
        .map(ZipEntry::getName)
        .filter(n -> n.endsWith(".class") && !n.startsWith("META-INF/"))
        .filter(n -> !n.endsWith("module-info.class") && !n.endsWith("package-info.class"))
        .forEach(n -> names.add(n.substring(0, n.length() - ".class".length())));
    Collections.sort(names);
    return names;
  }

  private static ZipFile open(Path jar) {
    try {
      return new ZipFile(jar.toFile());
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot open " + jar, e);
    }
  }

  private static byte[] bytes(ZipFile jar, String name) throws IOException {
    try (InputStream in = jar.getInputStream(jar.getEntry(name + ".class"))) {
      return in.readAllBytes();
    }
  }

  private static List<String> descriptorClasses(String descriptor) {
    List<String> names = new ArrayList<>();
    if (descriptor.startsWith("(")) {
      for (Type arg : Type.getArgumentTypes(descriptor)) {
        typeClass(arg).ifPresent(names::add);
      }
      typeClass(Type.getReturnType(descriptor)).ifPresent(names::add);
    } else {
      typeClass(Type.getType(descriptor)).ifPresent(names::add);
    }
    return names;
  }

  private static Optional<String> typeClass(Type type) {
    Type element = type.getSort() == Type.ARRAY ? type.getElementType() : type;
    return element.getSort() == Type.OBJECT
        ? Optional.of(element.getInternalName())
        : Optional.empty();
  }

  private Optional<ClassInfo> info(String name) {
    return classes.computeIfAbsent(name, this::read);
  }

  private Optional<ClassInfo> read(String name) {
    try {
      byte[] bytes = null;
      for (ZipFile jar : classpath) {
        ZipEntry entry = jar.getEntry(name + ".class");
        if (entry != null) {
          try (InputStream in = jar.getInputStream(entry)) {
            bytes = in.readAllBytes();
          }
          break;
        }
      }
      if (bytes == null) {
        bytes = jdkClass(name);
      }
      if (bytes == null) {
        return Optional.empty();
      }
      Set<String> methods = new HashSet<>();
      Set<String> fields = new HashSet<>();
      String[] supers = new String[1];
      List<String> interfaces = new ArrayList<>();
      new ClassReader(bytes)
          .accept(
              new ClassVisitor(Opcodes.ASM9) {
                @Override
                public void visit(
                    int version,
                    int access,
                    String n,
                    String signature,
                    String superName,
                    String[] ifaces) {
                  supers[0] = superName;
                  if (ifaces != null) {
                    interfaces.addAll(List.of(ifaces));
                  }
                }

                @Override
                public FieldVisitor visitField(
                    int access, String n, String descriptor, String signature, Object value) {
                  fields.add(n + " " + descriptor);
                  return null;
                }

                @Override
                public MethodVisitor visitMethod(
                    int access, String n, String descriptor, String signature, String[] ex) {
                  methods.add(n + descriptor);
                  return null;
                }
              },
              ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
      return Optional.of(new ClassInfo(supers[0], interfaces, methods, fields));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** A JDK class's file, from the run time image: {@code /packages/<package>/<module>}. */
  private byte[] jdkClass(String name) throws IOException {
    int slash = name.lastIndexOf('/');
    if (slash < 0) {
      return null;
    }
    Path packageDir = jrt.getPath("/packages", name.substring(0, slash).replace('/', '.'));
    if (!Files.isDirectory(packageDir)) {
      return null;
    }
    try (Stream<Path> modules = Files.list(packageDir)) {
      for (Path module : (Iterable<Path>) modules::iterator) {
        Path file = jrt.getPath("/modules", module.getFileName().toString(), name + ".class");
        if (Files.exists(file)) {
          return Files.readAllBytes(file);
        }
      }
    }
    return null;
  }

  /** The classes of {@code name}'s hierarchy, itself first; a missing one stops the walk. */
  private List<String> hierarchy(String name, Set<String> missing) {
    List<String> seen = new ArrayList<>();
    Deque<String> queue = new ArrayDeque<>(List.of(name));
    Set<String> visited = new HashSet<>();
    while (!queue.isEmpty()) {
      String next = queue.poll();
      if (!visited.add(next)) {
        continue;
      }
      Optional<ClassInfo> info = info(next);
      if (info.isEmpty()) {
        missing.add(next);
        continue;
      }
      seen.add(next);
      if (info.get().superName() != null) {
        queue.add(info.get().superName());
      }
      queue.addAll(info.get().interfaces());
    }
    return seen;
  }

  /** The references one class makes, checked as they are visited. */
  private final class Refs extends ClassVisitor {
    private final String self;
    private final Set<String> problems = new TreeSet<>();

    Refs(String self) {
      super(Opcodes.ASM9);
      this.self = self;
    }

    private void needClass(String internalName) {
      if (internalName == null) {
        return;
      }
      Type type = Type.getObjectType(internalName);
      if (type.getSort() == Type.ARRAY) {
        typeClass(type).ifPresent(this::needClass);
        return;
      }
      if (info(internalName).isEmpty()) {
        problems.add("class " + internalName);
      }
    }

    private void needDescriptor(String descriptor) {
      descriptorClasses(descriptor).forEach(this::needClass);
    }

    private void needMember(String owner, String name, String descriptor, boolean field) {
      if (owner.startsWith("[")) {
        typeClass(Type.getObjectType(owner)).ifPresent(this::needClass);
        return; // clone(), length and Object's methods
      }
      if (!field
          && (owner.equals("java/lang/invoke/MethodHandle")
              || owner.equals("java/lang/invoke/VarHandle"))) {
        return; // signature-polymorphic
      }
      needDescriptor(descriptor);
      Set<String> missing = new TreeSet<>();
      List<String> hierarchy = hierarchy(owner, missing);
      for (String c : hierarchy) {
        ClassInfo info = info(c).orElseThrow();
        if (field ? info.fields().contains(name + " " + descriptor)
            : info.methods().contains(name + descriptor)) {
          return;
        }
      }
      if (!missing.isEmpty()) {
        missing.forEach(m -> problems.add("class " + m));
      } else {
        problems.add(
            (field ? "field " + owner + "." + name + " " : "method " + owner + "." + name)
                + descriptor);
      }
    }

    private void needHandle(Handle handle) {
      boolean field = handle.getTag() <= Opcodes.H_PUTSTATIC;
      needMember(handle.getOwner(), handle.getName(), handle.getDesc(), field);
    }

    private void needConstant(Object value) {
      if (value instanceof Type type) {
        if (type.getSort() == Type.METHOD) {
          needDescriptor(type.getDescriptor());
        } else {
          typeClass(type).ifPresent(this::needClass);
        }
      } else if (value instanceof Handle handle) {
        needHandle(handle);
      }
    }

    @Override
    public void visit(
        int version,
        int access,
        String name,
        String signature,
        String superName,
        String[] interfaces) {
      needClass(superName);
      if (interfaces != null) {
        for (String i : interfaces) {
          needClass(i);
        }
      }
    }

    @Override
    public FieldVisitor visitField(
        int access, String name, String descriptor, String signature, Object value) {
      needDescriptor(descriptor);
      return null;
    }

    @Override
    public MethodVisitor visitMethod(
        int access, String name, String descriptor, String signature, String[] exceptions) {
      needDescriptor(descriptor);
      return new MethodVisitor(Opcodes.ASM9) {
        @Override
        public void visitTypeInsn(int opcode, String type) {
          needClass(type);
        }

        @Override
        public void visitFieldInsn(int opcode, String owner, String name, String descriptor) {
          needMember(owner, name, descriptor, true);
        }

        @Override
        public void visitMethodInsn(
            int opcode, String owner, String name, String descriptor, boolean isInterface) {
          needMember(owner, name, descriptor, false);
        }

        @Override
        public void visitInvokeDynamicInsn(
            String name, String descriptor, Handle bootstrap, Object... arguments) {
          needDescriptor(descriptor);
          needHandle(bootstrap);
          for (Object argument : arguments) {
            needConstant(argument);
          }
          if (bootstrap.getOwner().equals("java/lang/invoke/LambdaMetafactory")
              && arguments.length >= 1
              && arguments[0] instanceof Type erased) {
            // the functional interface must have the method the lambda implements
            needMember(
                Type.getReturnType(descriptor).getInternalName(),
                name,
                erased.getDescriptor(),
                false);
          }
        }

        @Override
        public void visitLdcInsn(Object value) {
          needConstant(value);
        }

        @Override
        public void visitMultiANewArrayInsn(String descriptor, int numDimensions) {
          needDescriptor(descriptor);
        }

        @Override
        public void visitTryCatchBlock(Label start, Label end, Label handler, String type) {
          needClass(type);
        }
      };
    }
  }
}
