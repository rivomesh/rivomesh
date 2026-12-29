import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import java.io.PrintWriter;

public class CandidateContracts {
    public static void main(String[] args) {
        var runner=LauncherFactory.create();
        var request=LauncherDiscoveryRequestBuilder.request();
        for(String test:args)request.selectors(DiscoverySelectors.selectClass(test));
        var listener=new SummaryGeneratingListener();
        runner.execute(request.build(),listener);
        var summary=listener.getSummary();
        summary.printTo(new PrintWriter(System.out,true));
        summary.printFailuresTo(new PrintWriter(System.out,true));
        if(summary.getTestsSucceededCount()==0 || summary.getTestsFoundCount()!=summary.getTestsSucceededCount()
                || summary.getTotalFailureCount()!=0)throw new AssertionError("incomplete");
    }
}
