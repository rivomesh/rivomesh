import io.github.rivomesh.PipelineConfig;
import java.nio.file.Path;

class Admission {
    public static void main(String[] args) throws Exception {
        for(String name:args){
            var file=Path.of(name);
            try{
                PipelineConfig.load(file).validate();
                System.out.println(file.getFileName()+" ADMITTED");
            }catch(IllegalArgumentException e){
                System.out.println(file.getFileName()+" REJECTED "+e.getMessage());
            }
        }
    }
}
