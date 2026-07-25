package binary.stack;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationContext;

import binary.stack.config.StackConfig;
import binary.stack.service.TransportSocket;
import binary.stack.util.StackContext;
import binary.stack.util.KafkaOnlineOffline;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = {"binary.stack", "tmt.metric"})
public class StackApplication implements CommandLineRunner {

	@Autowired
	TransportSocket transportSocket;

	@Autowired
	ApplicationContext applicationContext;

	@Autowired
	private StackConfig config;

	@Autowired
	private KafkaOnlineOffline KafkaOnlineOffline;

	public static void main(String[] args) {

		System.out.println("Starting Application ");
		SpringApplication application = new SpringApplication(StackApplication.class);

		ApplicationContext applicationContext = application.run(args);

	}




	@Override
	public void run(String... args) throws Exception {

		StackContext.createContext(applicationContext);

		System.out.println("StackConfig bean " + applicationContext.getBean("stackConfig"));

		if (config.getEnableKafkaSwicth() == 1)
			KafkaOnlineOffline.swicthKafka();

		transportSocket.initSocket();

	}

}
