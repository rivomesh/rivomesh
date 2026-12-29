import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.cdc.Codec;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;

/** Use the previous distribution's own codec and model. No candidate dependencies in its class loader. */
final class OriginalUpgrade {
    static NativeMessage roundTrip(NativeMessage original) throws Exception {
        var previous=System.getenv("FD_PREVIOUS_JAR");
        String encoded=Codec.encode(original);
        if(previous!=null){
            var url=Path.of(previous).toRealPath().toUri().toURL();
            try(var old=new URLClassLoader(new URL[]{url},ClassLoader.getPlatformClassLoader())){
                var codec=old.loadClass(Codec.class.getName());
                var type=old.loadClass(NativeMessage.class.getName());
                var decode=codec.getMethod("decode",String.class,Class.class);
                var encode=codec.getMethod("encode",Object.class);
                var oldRecord=decode.invoke(null,encoded,type);
                var upgraded=Codec.decode((String)encode.invoke(null,oldRecord),NativeMessage.class);
                if(!original.equals(upgraded))throw new AssertionError("upgrade changed original");
                var rolledBack=decode.invoke(null,Codec.encode(upgraded),type);
                if(!oldRecord.equals(rolledBack))throw new AssertionError("rollback changed original");
                encoded=(String)encode.invoke(null,rolledBack);
                System.out.println("COMPAT "+original.delivery().orderScope()+" old -> candidate -> old");
            }
        }
        var restored=Codec.decode(encoded,NativeMessage.class);
        if(!original.equals(restored))throw new AssertionError("restart changed original");
        return restored;
    }
}
