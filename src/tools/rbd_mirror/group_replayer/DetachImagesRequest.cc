// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/group_replayer/DetachImagesRequest.h"
#include "include/Context.h"
#include "include/ceph_assert.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/group/RemoveImageRequest.h"
#include "tools/rbd_mirror/ImageReplayer.h"
#include "tools/rbd_mirror/Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::group_replayer::" \
                           << "DetachImagesRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace group_replayer {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

template <typename I>
void DetachImagesRequest<I>::send() {
  dout(10) << "group_id=" << m_local_group_id << ", images="
           << m_images.size() << dendl;

  if (m_images.empty()) {
    finish(0);
    return;
  }
  list_group_images();
}

template <typename I>
void DetachImagesRequest<I>::list_group_images() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  librbd::cls_client::group_image_list_start(&op, m_start_after, MAX_RETURN);

  m_out_bl.clear();
  auto aio_comp = create_rados_callback<
    DetachImagesRequest<I>, &DetachImagesRequest<I>::handle_list_group_images>(this);
  int r = m_local_io_ctx.aio_operate(
    librbd::util::group_header_name(m_local_group_id), aio_comp, &op,
    &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

template <typename I>
void DetachImagesRequest<I>::handle_list_group_images(int r) {
  dout(10) << "r=" << r << dendl;

  std::vector<cls::rbd::GroupImageStatus> images;
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::group_image_list_finish(&it, &images);
  }
  if (r < 0) {
    derr << "failed to list group images: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  for (const auto& image : images) {
    m_group_images.insert(image.spec);
  }

  if (images.size() == MAX_RETURN) {
    m_start_after = images.rbegin()->spec;
    list_group_images();
    return;
  }

  start_next_image_detach();
}

template <typename I>
void DetachImagesRequest<I>::start_next_image_detach() {
  if (m_images.empty()) {
    notify_detach();
    return;
  }

  m_image = m_images.front();
  m_images.pop_front();

  dout(10) << "image_id=" << m_image.first.image_id
           << ", global_image_id=" << m_image.second << dendl;
  stop_image_replayer();
}

template <typename I>
void DetachImagesRequest<I>::stop_image_replayer() {
  dout(10) << dendl;

  // Take the group ImageReplayer out of the list first, so the
  // GroupReplayer image replayer check never sees it while it is stopping.
  m_image_replayer = nullptr;
  if (m_image_replayers != nullptr) {
    for (auto it = m_image_replayers->begin(); it != m_image_replayers->end();
         ++it) {
      if (it->second != nullptr &&
          it->second->get_global_image_id() == m_image.second) {
        m_image_replayer = it->second;
        m_stopping_replayers.splice(m_stopping_replayers.end(),
                                    *m_image_replayers, it);
        break;
      }
    }
  }

  if (m_image_replayer == nullptr) {
    dout(10) << "no image replayer for " << m_image.second << dendl;
    set_image_type_standalone();
    return;
  }

  Context *ctx = librbd::util::create_async_context_callback(
    m_threads->work_queue,
    create_context_callback<DetachImagesRequest<I>,
      &DetachImagesRequest<I>::handle_stop_image_replayer>(this));

  m_image_replayer->stop(ctx);
}

template <typename I>
void DetachImagesRequest<I>::handle_stop_image_replayer(int r) {
  dout(10) << "r=" << r << dendl;

  ceph_assert(m_image_replayer != nullptr);
  ceph_assert(m_image_replayer->is_stopped());
  m_image_replayer->destroy();
  m_image_replayer = nullptr;
  m_stopping_replayers.clear();

  set_image_type_standalone();
}

template <typename I>
void DetachImagesRequest<I>::set_image_type_standalone() {
  dout(10) << dendl;

  int r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
                                     m_image.first.pool_id, {},
                                     &m_image_io_ctx);
  if (r < 0) {
    derr << "failed to open local image pool " << m_image.first.pool_id
         << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  cls::rbd::GroupSpec group_spec;
  r = librbd::cls_client::image_group_get(&m_image_io_ctx,
        librbd::util::header_name(m_image.first.image_id), &group_spec);

  if (r < 0 && r != -ENOENT) {
    derr << "failed to set image mirror type to standalone: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  if (group_spec.is_valid() &&
      (group_spec.group_id != m_local_group_id ||
       group_spec.pool_id != m_local_io_ctx.get_id())) {
    // The image already belongs to another group, do not change its mirror
    // type back to standalone and don't send DETACH notification
    dout(10) << "image_id=" << m_image.first.image_id
             << " already belongs to group " << group_spec.group_id << dendl;
    // This can occur once we allow multiple images to detach once
    // when for one image already RemoveImageRequest is done but becuase of
    // some error we started the state machine again
    start_next_image_detach();
    return;
  }

  cls::rbd::MirrorImage mirror_image;
  r = librbd::cls_client::mirror_image_get(
    &m_image_io_ctx, m_image.first.image_id, &mirror_image);
  if (r == -ENOENT) {
    // The image is gone, nothing left to detach.
    dout(10) << "mirror image metadata is gone" << dendl;
    remove_group_image();
    return;
  } else if (r < 0) {
    derr << "failed to retrieve mirroring state: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    // An image that is being disabled or removed is handled by
    // image removal path
    dout(10) << "mirror image state=" << mirror_image.state
             << ", skipping" << dendl;
    start_next_image_detach();
    return;
  }

  if (mirror_image.type != cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE) {
    mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE;
    r = librbd::cls_client::mirror_image_set(
      &m_image_io_ctx, m_image.first.image_id, mirror_image);
    if (r < 0) {
      derr << "failed to set image mirror type to standalone: "
           << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }
  }

  m_detached_images.emplace_back(m_image.first.image_id,
                                 mirror_image.global_image_id);
  remove_group_image();
}

template <typename I>
void DetachImagesRequest<I>::remove_group_image() {
  dout(10) << dendl;

  // A previous attempt can have removed the image already. Do not call
  // RemoveImageRequest again it could re-create the group entry.
  if (m_group_images.erase(m_image.first) == 0) {
    dout(10) << "image_id=" << m_image.first.image_id
             << " is not a group member anymore" << dendl;
    set_image_type_standalone();
    return;
  }

  Context *ctx = librbd::util::create_async_context_callback(
    m_threads->work_queue,
    create_context_callback<DetachImagesRequest<I>,
      &DetachImagesRequest<I>::handle_remove_group_image>(this));

  auto req = librbd::group::RemoveImageRequest<I>::create(
    m_local_io_ctx, m_local_group_id, m_image_io_ctx, m_image.first.image_id,
    ctx);
  req->send();
}

template <typename I>
void DetachImagesRequest<I>::handle_remove_group_image(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "failed to remove image from group: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  start_next_image_detach();
}

template <typename I>
void DetachImagesRequest<I>::notify_detach() {
  dout(10) << "detached images=" << m_detached_images.size() << dendl;

  if (m_detached_images.empty()) {
    finish(0);
    return;
  }

  auto ctx = create_context_callback<
    DetachImagesRequest<I>, &DetachImagesRequest<I>::handle_notify_detach>(this);

  auto gather = new C_Gather(g_ceph_context, ctx);
  for (const auto& [image_id, global_image_id] : m_detached_images) {
    cls::rbd::GroupSpec group_spec;
    int r = librbd::cls_client::image_group_get(
        &m_image_io_ctx, librbd::util::header_name(image_id),
        &group_spec);

    if (r < 0 && r != -ENOENT) {
      derr << "failed to set image mirror type to standalone: "
           << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }

    if (group_spec.is_valid()) {
      // TODO: changes need to be made on ImageMap side.
      // If the image is already added another group on primary and the new group
      // BootstrapRequest just waits for RemoveImageRequest for the image on the currrent
      // group, so there is a small window after pefroming RemoveImaeRequest to this step
      // The local image can be already added to another group, if we senf DETACH now
      // it may overwrite the ATTACH send by the new group on this image. So currently
      // we are skipping it but this creates an issue of group image count not getting upadted
      // The proper fix is always send the DETACH notifcation, the receiver should check
      // whetehr the notifcation is applicable or current for the cirrnt image i.e
      // checking the current image group status and the group data on notification
      continue;
    }

    librbd::MirroringWatcher<I>::notify_group_membership_updated(
      m_local_io_ctx, image_id, global_image_id, m_local_group_id,
      m_global_group_id, m_group_images.size(),
      librbd::mirroring_watcher::GROUP_MEMBERSHIP_DETACH, gather->new_sub());
  }
  gather->activate();
}

template <typename I>
void DetachImagesRequest<I>::handle_notify_detach(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "failed to send detach notification: " << cpp_strerror(r)
         << dendl;
  }

  finish(r);
}

template <typename I>
void DetachImagesRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace group_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::group_replayer::DetachImagesRequest<librbd::ImageCtx>;
