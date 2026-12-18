package cn.ussshenzhou.notenoughbandwidth;

import net.minecraft.entity.player.EntityPlayerMP;
import net.minecraft.network.NetworkManager;

import cn.ussshenzhou.notenoughbandwidth.network.NebNetwork;
import cn.ussshenzhou.notenoughbandwidth.session.NebSessionRegistry;
import cn.ussshenzhou.notenoughbandwidth.stat.RemoteStats;
import cpw.mods.fml.common.eventhandler.SubscribeEvent;
import cpw.mods.fml.common.gameevent.PlayerEvent.PlayerLoggedInEvent;
import cpw.mods.fml.common.network.FMLNetworkEvent;

public class NebConnectionListener {

    @SubscribeEvent
    public void onPlayerLoggedIn(PlayerLoggedInEvent event) {
        if (!(event.player instanceof EntityPlayerMP player)) {
            return;
        }
        NetworkManager manager = player.playerNetServerHandler.netManager;
        if (manager.isLocalChannel()) {
            return;
        }
        if (NebSessionRegistry.of(manager) == null) {
            NebLog.warn("No NEB session for {}; that connection stays uncompressed.", manager.getSocketAddress());
            return;
        }
        NebNetwork.greet(manager);
    }

    @SubscribeEvent
    public void onClientDisconnected(FMLNetworkEvent.ClientDisconnectionFromServerEvent event) {
        RemoteStats.clear();
    }
}
