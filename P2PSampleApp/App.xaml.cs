using System.Windows;

namespace P2PSampleApp
{
    public partial class App : Application
    {
        protected override void OnStartup(StartupEventArgs e)
        {
            base.OnStartup(e);
            P2PLib.Initialize();
        }

        protected override void OnExit(ExitEventArgs e)
        {
            P2PLib.Shutdown();
            base.OnExit(e);
        }
    }
}
