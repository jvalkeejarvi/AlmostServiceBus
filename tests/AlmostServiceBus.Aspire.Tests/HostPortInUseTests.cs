using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Aspire.Hosting;
using AlmostServiceBus.Aspire.Hosting;

namespace AlmostServiceBus.Aspire.Tests;

public class HostPortInUseTests
{
    [Fact]
    public async Task Host_exits_with_an_error_when_its_port_is_already_in_use()
    {
        using var holder = new TcpListener(IPAddress.Loopback, 0);
        holder.Start();
        var heldPort = ((IPEndPoint)holder.LocalEndpoint).Port;

        var builder = DistributedApplication.CreateBuilder(Array.Empty<string>());
        var resource = builder.AddServiceBusEmulator("servicebus").Resource;
        var hostDll = Path.Combine(resource.WorkingDirectory, "AlmostServiceBus.Host.dll");

        var psi = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var arg in new[] { "exec", hostDll, "--Port", heldPort.ToString(), "--DashboardPort", "0" })
            psi.ArgumentList.Add(arg);

        var stderr = new StringBuilder();
        using var host = Process.Start(psi)!;
        try
        {
            host.OutputDataReceived += (_, _) => { };
            host.ErrorDataReceived += (_, e) =>
            {
                if (e.Data is not null)
                    lock (stderr) stderr.AppendLine(e.Data);
            };
            host.BeginOutputReadLine();
            host.BeginErrorReadLine();

            using var exitTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            try
            {
                await host.WaitForExitAsync(exitTimeout.Token);
            }
            catch (OperationCanceledException)
            {
                Assert.Fail($"Host was still running 60s after starting on port {heldPort}, which another listener holds");
            }

            Assert.NotEqual(0, host.ExitCode);
            lock (stderr) Assert.Contains(heldPort.ToString(), stderr.ToString());
        }
        finally
        {
            if (!host.HasExited)
                host.Kill(entireProcessTree: true);
        }
    }
}
